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

package org.apache.iotdb.calc.execution.operator.source.relational.aggregation;

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.utils.ObjectTypeUtils;
import org.apache.iotdb.commons.udf.utils.UDFDataTypeTransformer;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.type.ObjectType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.io.File;
import java.time.LocalDate;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static org.apache.tsfile.read.common.type.BlobType.BLOB;

public class RecordIterator implements Iterator<Record> {

  public static final String OBJECT_ERR_MSG =
      CalcMessages
          .EXCEPTION_OBJECT_TYPE_ONLY_SUPPORT_GETSTRING_GETOBJECTFILE_OBJECTLENGTH_AND_READOBJECT_3C0EC792;

  private final List<Column> childrenColumns;
  private final List<org.apache.tsfile.read.common.type.Type> dataTypes;
  private final int positionCount;
  protected int currentIndex;

  public RecordIterator(
      List<Column> childrenColumns,
      List<org.apache.tsfile.read.common.type.Type> dataTypes,
      int positionCount) {
    this.childrenColumns = childrenColumns;
    this.dataTypes = dataTypes;
    this.positionCount = positionCount;
    if (childrenColumns.size() != dataTypes.size()) {
      throw new IllegalArgumentException(
          CalcMessages.EXCEPTION_SIZE_CHILDRENCOLUMNS_DATATYPES_SHOULD_SAME_6EA43EA8);
    }
  }

  protected int getCurrentIndex() {
    return currentIndex++;
  }

  @Override
  public boolean hasNext() {
    return currentIndex < positionCount;
  }

  @Override
  public Record next() {
    return new RecordImpl(childrenColumns, dataTypes, getCurrentIndex());
  }

  private static class RecordImpl implements Record {

    private final List<Column> childrenColumns;
    private final List<org.apache.tsfile.read.common.type.Type> dataTypes;
    private final int index;

    private RecordImpl(
        List<Column> childrenColumns,
        List<org.apache.tsfile.read.common.type.Type> dataTypes,
        int index) {
      this.childrenColumns = childrenColumns;
      this.dataTypes = dataTypes;
      this.index = index;
    }

    @Override
    public int getInt(int columnIndex) {
      return childrenColumns.get(columnIndex).getInt(index);
    }

    @Override
    public long getLong(int columnIndex) {
      return childrenColumns.get(columnIndex).getLong(index);
    }

    @Override
    public float getFloat(int columnIndex) {
      return childrenColumns.get(columnIndex).getFloat(index);
    }

    @Override
    public double getDouble(int columnIndex) {
      return childrenColumns.get(columnIndex).getDouble(index);
    }

    @Override
    public boolean getBoolean(int columnIndex) {
      return childrenColumns.get(columnIndex).getBoolean(index);
    }

    @Override
    public Binary getBinary(int columnIndex) {
      if (childrenColumns.get(columnIndex).isNull(index)) {
        return null;
      }
      org.apache.tsfile.read.common.type.Type type = dataTypes.get(columnIndex);
      if (type == ObjectType.OBJECT) {
        throw new UnsupportedOperationException(OBJECT_ERR_MSG);
      }
      if (type == org.apache.tsfile.read.common.type.VariantType.VARIANT) {
        TsPrimitiveType value = getVariantValueSafely(columnIndex);
        if (value == null) {
          return null;
        }
        if (value.getDataType() == org.apache.tsfile.enums.TSDataType.OBJECT) {
          throw new UnsupportedOperationException(OBJECT_ERR_MSG);
        }
      }
      return getBinarySafely(columnIndex);
    }

    private Binary getBinarySafely(int columnIndex) {
      return childrenColumns.get(columnIndex).getBinary(index);
    }

    @Override
    public String getString(int columnIndex) {
      if (childrenColumns.get(columnIndex).isNull(index)) {
        return null;
      }
      org.apache.tsfile.read.common.type.Type type = dataTypes.get(columnIndex);
      if (type == org.apache.tsfile.read.common.type.VariantType.VARIANT) {
        TsPrimitiveType value = getVariantValueSafely(columnIndex);
        if (value == null) {
          return null;
        }
        type = org.apache.tsfile.read.common.type.Type.fromTsDataType(value.getDataType());
      }
      Binary binary = childrenColumns.get(columnIndex).getBinary(index);
      if (type == ObjectType.OBJECT) {
        return BytesUtils.parseObjectByteArrayToString(binary.getValues());
      } else if (type == BLOB) {
        return BytesUtils.parseBlobByteArrayToString(binary.getValues());
      } else {
        return binary.getStringValue(TSFileConfig.STRING_CHARSET);
      }
    }

    @Override
    public LocalDate getLocalDate(int columnIndex) {
      return DateUtils.parseIntToLocalDate(childrenColumns.get(columnIndex).getInt(index));
    }

    @Override
    public TsPrimitiveType getVariant(int columnIndex) {
      return getVariantValueSafely(columnIndex);
    }

    /** Returns null for a SQL NULL VARIANT cell before inspecting its runtime type. */
    private TsPrimitiveType getVariantValueSafely(int columnIndex) {
      Column column = childrenColumns.get(columnIndex);
      if (column.isNull(index)) {
        return null;
      }
      return column.getTsPrimitiveType(index);
    }

    @Override
    public Object getObject(int columnIndex) {
      if (childrenColumns.get(columnIndex).isNull(index)) {
        return null;
      }
      org.apache.tsfile.read.common.type.Type type = dataTypes.get(columnIndex);
      if (type == ObjectType.OBJECT) {
        throw new UnsupportedOperationException(OBJECT_ERR_MSG);
      }
      if (type == org.apache.tsfile.read.common.type.VariantType.VARIANT) {
        TsPrimitiveType value = getVariantValueSafely(columnIndex);
        if (value == null) {
          return null;
        }
        if (value.getDataType() == org.apache.tsfile.enums.TSDataType.OBJECT) {
          throw new UnsupportedOperationException(OBJECT_ERR_MSG);
        }
      }
      return childrenColumns.get(columnIndex).getObject(index);
    }

    @Override
    public Optional<File> getObjectFile(int columnIndex) {
      if (!isObjectValue(columnIndex)) {
        throw new UnsupportedOperationException(CalcMessages.CURRENT_COLUMN_IS_NOT_OBJECT_COLUMN);
      }
      return ObjectTypeUtils.getObjectPathFromBinary(getBinarySafely(columnIndex));
    }

    @Override
    public long objectLength(int columnIndex) {
      if (!isObjectValue(columnIndex)) {
        throw new UnsupportedOperationException(CalcMessages.CURRENT_COLUMN_IS_NOT_OBJECT_COLUMN);
      }
      Binary binary = getBinarySafely(columnIndex);
      return ObjectTypeUtils.getObjectLength(binary);
    }

    private boolean isObjectValue(int columnIndex) {
      org.apache.tsfile.read.common.type.Type type = dataTypes.get(columnIndex);
      if (type == ObjectType.OBJECT) {
        return true;
      }
      if (type == org.apache.tsfile.read.common.type.VariantType.VARIANT) {
        TsPrimitiveType value = getVariantValueSafely(columnIndex);
        return value != null && value.getDataType() == org.apache.tsfile.enums.TSDataType.OBJECT;
      }
      return false;
    }

    @Override
    public Binary readObject(int columnIndex, long offset, int length) {
      throw new UnsupportedOperationException(CalcMessages.READ_OBJECT_IS_NOT_SUPPORTED);
    }

    @Override
    public Binary readObject(int columnIndex) {
      return readObject(columnIndex, 0L, -1);
    }

    @Override
    public Type getDataType(int columnIndex) {
      org.apache.tsfile.read.common.type.Type declaredType = dataTypes.get(columnIndex);
      if (declaredType.getTypeEnum().name().equals(TSDataType.VARIANT.name())) {
        return UDFDataTypeTransformer.transformToUDFDataType(
            getVariantType(childrenColumns.get(columnIndex), index));
      }
      return UDFDataTypeTransformer.transformReadTypeToUDFDataType(declaredType);
    }

    private static TSDataType getVariantType(Column column, int index) {
      Column source = column;
      int sourceIndex = index;
      if (column instanceof RunLengthEncodedColumn runLengthEncodedColumn) {
        source = runLengthEncodedColumn.getValue();
        sourceIndex = 0;
      }
      return source instanceof VariantColumn variantColumn
          ? variantColumn.getType(sourceIndex)
          : TSDataType.VARIANT;
    }

    @Override
    public boolean isNull(int columnIndex) {
      return childrenColumns.get(columnIndex).isNull(index);
    }

    @Override
    public int size() {
      return childrenColumns.size();
    }
  }
}
