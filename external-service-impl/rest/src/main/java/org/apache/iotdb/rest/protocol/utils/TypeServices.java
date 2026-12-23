/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.rest.protocol.utils;

import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.rest.i18n.RestMessages;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.VariantArray;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Type-specific column writers used by the REST insert handlers. */
public final class TypeServices {

  public static final TypeService<ColumnWriter> INSERT_TABLET_COLUMN_WRITER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN -> TypeServices::writeBooleanColumn;
            case INT32, DATE -> TypeServices::writeIntColumn;
            case INT64, TIMESTAMP -> TypeServices::writeLongColumn;
            case FLOAT -> TypeServices::writeFloatColumn;
            case DOUBLE -> TypeServices::writeDoubleColumn;
            case TEXT, BLOB, STRING -> TypeServices::writeBinaryColumn;
            case VARIANT, OBJECT, ROW, UNKNOWN, VECTOR ->
                (valueAccessor, rowCount, bitMap) -> {
                  throw new IllegalArgumentException(
                      RestMessages.INVALID_INPUT + type.getTypeEnum());
                };
          };

  @FunctionalInterface
  private interface VariantCellWriter {
    void write(VariantArray values, int row, TSDataType type, Object value);
  }

  private static final TypeService<VariantCellWriter> VARIANT_CELL_WRITER =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN ->
                (values, row, actual, value) -> values.setBoolean(row, parseBoolean(value));
            case INT32 ->
                (values, row, actual, value) ->
                    values.setInt(row, Integer.parseInt(value.toString()));
            case DATE ->
                (values, row, actual, value) ->
                    values.setInt(
                        row,
                        value instanceof String date
                            ? DateUtils.parseDateExpressionToInt(date)
                            : Integer.parseInt(value.toString()),
                        actual);
            case INT64, TIMESTAMP ->
                (values, row, actual, value) ->
                    values.setLong(row, Long.parseLong(value.toString()), actual);
            case FLOAT ->
                (values, row, actual, value) ->
                    values.setFloat(row, Float.parseFloat(value.toString()));
            case DOUBLE ->
                (values, row, actual, value) ->
                    values.setDouble(row, Double.parseDouble(value.toString()));
            case STRING, TEXT, BLOB ->
                (values, row, actual, value) -> {
                  if (!(value instanceof String text)) {
                    throw invalidVariantCell(row);
                  }
                  values.setBinary(row, new Binary(text, StandardCharsets.UTF_8), actual);
                };
            case OBJECT, ROW, VARIANT, VECTOR, UNKNOWN ->
                (values, row, actual, value) -> {
                  throw invalidVariantCell(row);
                };
          };

  static {
    INSERT_TABLET_COLUMN_WRITER_SERVICE.check();
    VARIANT_CELL_WRITER.check();
  }

  /** Table-model insertTablet accepts a typed JSON cell or null for each VARIANT row. */
  public static VariantArray writeVariantColumn(ValueAccessor input, int rowCount, BitMap bitMap) {
    VariantArray values = new VariantArray(rowCount);
    for (int row = 0; row < rowCount; row++) {
      Object cell = input.get(row);
      if (cell == null) {
        bitMap.mark(row);
        continue;
      }
      if (!(cell instanceof Map<?, ?> map)
          || !(map.get("type") instanceof String name)
          || map.get("value") == null) {
        throw invalidVariantCell(row);
      }
      TSDataType type = TSDataType.valueOf(name.toUpperCase(Locale.ROOT));
      VARIANT_CELL_WRITER
          .call(Type.fromTsDataType(type))
          .write(values, row, type, map.get("value"));
    }
    return values;
  }

  private static IllegalArgumentException invalidVariantCell(int row) {
    return new IllegalArgumentException(
        String.format(
            RestMessages
                .EXCEPTION_INVALID_VARIANT_CELL_AT_ROW_ARG_EXPECTED_A_SUPPORTED_TYPE_AND_A_MATCHING_VALUE_8708ACCB,
            row));
  }

  private static boolean parseBoolean(Object data) {
    if ("1".equals(data.toString())) {
      return true;
    }
    if ("0".equals(data.toString())) {
      return false;
    }
    if (data instanceof Boolean value) {
      return value;
    }
    throw new IllegalArgumentException(RestMessages.INVALID_INPUT + TSDataType.BOOLEAN);
  }

  private static Object writeBooleanColumn(
      ValueAccessor valueAccessor, int rowCount, BitMap bitMap) {
    boolean[] values = new boolean[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
      } else {
        values[rowIndex] = parseBoolean(data);
      }
    }
    return values;
  }

  private static Object writeIntColumn(ValueAccessor valueAccessor, int rowCount, BitMap bitMap)
      throws WriteProcessRejectException {
    int[] values = new int[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
      } else if (data instanceof Integer) {
        values[rowIndex] = (int) data;
      } else {
        throw unsupportedValue(data);
      }
    }
    return values;
  }

  private static Object writeLongColumn(ValueAccessor valueAccessor, int rowCount, BitMap bitMap)
      throws WriteProcessRejectException {
    long[] values = new long[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
      } else if (data instanceof Integer) {
        values[rowIndex] = (int) data;
      } else if (data instanceof Long) {
        values[rowIndex] = (long) data;
      } else {
        throw unsupportedValue(data);
      }
    }
    return values;
  }

  private static Object writeFloatColumn(ValueAccessor valueAccessor, int rowCount, BitMap bitMap) {
    float[] values = new float[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
      } else {
        values[rowIndex] = Float.parseFloat(String.valueOf(data));
      }
    }
    return values;
  }

  private static Object writeDoubleColumn(
      ValueAccessor valueAccessor, int rowCount, BitMap bitMap) {
    double[] values = new double[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
      } else {
        values[rowIndex] = Double.parseDouble(String.valueOf(data));
      }
    }
    return values;
  }

  private static Object writeBinaryColumn(
      ValueAccessor valueAccessor, int rowCount, BitMap bitMap) {
    Binary[] values = new Binary[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      Object data = valueAccessor.get(rowIndex);
      if (data == null) {
        bitMap.mark(rowIndex);
        values[rowIndex] = new Binary(new byte[0]);
      } else {
        values[rowIndex] = new Binary(data.toString().getBytes(StandardCharsets.UTF_8));
      }
    }
    return values;
  }

  private static WriteProcessRejectException unsupportedValue(Object value) {
    return new WriteProcessRejectException(
        String.format(
            RestMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_3D7368DD,
            Objects.toString(value.getClass())));
  }

  @FunctionalInterface
  public interface ValueAccessor {
    Object get(int rowIndex);
  }

  @FunctionalInterface
  public interface ColumnWriter {
    Object write(ValueAccessor valueAccessor, int rowCount, BitMap bitMap)
        throws WriteProcessRejectException;
  }

  private TypeServices() {}
}
