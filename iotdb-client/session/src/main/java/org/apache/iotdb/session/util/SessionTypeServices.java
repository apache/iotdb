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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.session.util;

import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.i18n.SessionMessages;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.apache.tsfile.write.record.Tablet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDate;

/** Type-specific operations used by the Session record-value wire format. */
final class SessionTypeServices {

  private static final int EMPTY_DATE_INT = 10000101;

  private static final TypeService<ValueLengthCalculator> VALUE_LENGTH_CALCULATOR_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN -> value -> Byte.BYTES;
            case INT32, DATE -> value -> Integer.BYTES;
            case INT64, TIMESTAMP -> value -> Long.BYTES;
            case FLOAT -> value -> Float.BYTES;
            case DOUBLE -> value -> Double.BYTES;
            case TEXT, STRING, OBJECT -> value -> Integer.BYTES + getTextBytes(value).length;
            case BLOB -> value -> Integer.BYTES + ((Binary) value).getValues().length;
            case ROW, UNKNOWN, VECTOR ->
                value -> {
                  throw unsupportedDataType(type.getTypeEnum());
                };
          };

  private static final TypeService<ValueWriter> VALUE_WRITER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN -> (value, buffer) -> ReadWriteIOUtils.write((Boolean) value, buffer);
            case INT32 -> (value, buffer) -> ReadWriteIOUtils.write((Integer) value, buffer);
            case DATE ->
                (value, buffer) ->
                    ReadWriteIOUtils.write(
                        DateUtils.parseDateExpressionToInt((LocalDate) value), buffer);
            case INT64, TIMESTAMP ->
                (value, buffer) -> ReadWriteIOUtils.write((Long) value, buffer);
            case FLOAT -> (value, buffer) -> ReadWriteIOUtils.write((Float) value, buffer);
            case DOUBLE -> (value, buffer) -> ReadWriteIOUtils.write((Double) value, buffer);
            case TEXT, STRING ->
                (value, buffer) -> {
                  byte[] bytes = getTextBytes(value);
                  ReadWriteIOUtils.write(bytes.length, buffer);
                  buffer.put(bytes);
                };
            case BLOB ->
                (value, buffer) -> {
                  byte[] bytes = ((Binary) value).getValues();
                  ReadWriteIOUtils.write(bytes.length, buffer);
                  buffer.put(bytes);
                };
            // OBJECT was accepted by length calculation historically, but not by value writing.
            case OBJECT, ROW, UNKNOWN, VECTOR ->
                (value, buffer) -> {
                  throw unsupportedDataType(type.getTypeEnum());
                };
          };

  private static final TypeService<TabletColumnOccupationCalculator>
      TABLET_COLUMN_OCCUPATION_CALCULATOR_SERVICE =
          type ->
              switch (type.getTypeEnum()) {
                case BOOLEAN -> (values, columnIndex, rowSize) -> rowSize;
                case INT32, FLOAT, DATE ->
                    (values, columnIndex, rowSize) -> rowSize * Integer.BYTES;
                case INT64, DOUBLE, TIMESTAMP ->
                    (values, columnIndex, rowSize) -> rowSize * Long.BYTES;
                case TEXT, BLOB, STRING, OBJECT ->
                    (values, columnIndex, rowSize) -> {
                      int occupation = rowSize * Integer.BYTES;
                      Binary[] binaries = (Binary[]) values[columnIndex];
                      for (int rowIndex = 0; rowIndex < rowSize; rowIndex++) {
                        occupation +=
                            binaries[rowIndex] != null
                                ? binaries[rowIndex].getLength()
                                : Binary.EMPTY_VALUE.getLength();
                      }
                      return occupation;
                    };
                case ROW, UNKNOWN, VECTOR ->
                    (values, columnIndex, rowSize) -> {
                      throw unsupportedTabletDataType(type.getTypeEnum());
                    };
              };

  private static final TypeService<TabletValueWriter> TABLET_VALUE_WRITER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT32 ->
                (tablet, columnIndex, valueBuffer) -> {
                  int[] values = (int[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.putInt(
                        tablet.isNull(index, columnIndex) ? Integer.MIN_VALUE : values[index]);
                  }
                };
            case INT64, TIMESTAMP ->
                (tablet, columnIndex, valueBuffer) -> {
                  long[] values = (long[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.putLong(
                        tablet.isNull(index, columnIndex) ? Long.MIN_VALUE : values[index]);
                  }
                };
            case FLOAT ->
                (tablet, columnIndex, valueBuffer) -> {
                  float[] values = (float[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.putFloat(
                        tablet.isNull(index, columnIndex) ? Float.MIN_VALUE : values[index]);
                  }
                };
            case DOUBLE ->
                (tablet, columnIndex, valueBuffer) -> {
                  double[] values = (double[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.putDouble(
                        tablet.isNull(index, columnIndex) ? Double.MIN_VALUE : values[index]);
                  }
                };
            case BOOLEAN ->
                (tablet, columnIndex, valueBuffer) -> {
                  boolean[] values = (boolean[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.put(
                        BytesUtils.boolToByte(!tablet.isNull(index, columnIndex) && values[index]));
                  }
                };
            case TEXT, STRING, BLOB, OBJECT ->
                (tablet, columnIndex, valueBuffer) -> {
                  Binary[] values = (Binary[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    Binary value =
                        !tablet.isNull(index, columnIndex) && values[index] != null
                            ? values[index]
                            : Binary.EMPTY_VALUE;
                    valueBuffer.putInt(value.getLength());
                    valueBuffer.put(value.getValues());
                  }
                };
            case DATE ->
                (tablet, columnIndex, valueBuffer) -> {
                  LocalDate[] values = (LocalDate[]) tablet.getValues()[columnIndex];
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    valueBuffer.putInt(
                        !tablet.isNull(index, columnIndex) && values[index] != null
                            ? DateUtils.parseDateExpressionToInt(values[index])
                            : EMPTY_DATE_INT);
                  }
                };
            case ROW, UNKNOWN, VECTOR ->
                (tablet, columnIndex, valueBuffer) -> {
                  throw unsupportedTabletDataType(type.getTypeEnum());
                };
          };

  private static final TypeService<TabletValueEncoder> TABLET_VALUE_ENCODER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT32 ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  int[] values = (int[]) tablet.getValues()[columnIndex];
                  int lastNonNullValue = 0;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case INT64, TIMESTAMP ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  long[] values = (long[]) tablet.getValues()[columnIndex];
                  long lastNonNullValue = 0;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case FLOAT ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  float[] values = (float[]) tablet.getValues()[columnIndex];
                  float lastNonNullValue = 0.0f;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case DOUBLE ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  double[] values = (double[]) tablet.getValues()[columnIndex];
                  double lastNonNullValue = 0.0;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case BOOLEAN ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  boolean[] values = (boolean[]) tablet.getValues()[columnIndex];
                  boolean lastNonNullValue = false;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case TEXT, STRING, BLOB ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  Binary[] values = (Binary[]) tablet.getValues()[columnIndex];
                  Binary lastNonNullValue = Binary.EMPTY_VALUE;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex) && values[index] != null) {
                      lastNonNullValue = values[index];
                    }
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case DATE ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  LocalDate[] values = (LocalDate[]) tablet.getValues()[columnIndex];
                  int lastNonNullValue = EMPTY_DATE_INT;
                  for (int index = 0; index < tablet.getRowSize(); index++) {
                    if (!tablet.isNull(index, columnIndex)) {
                      lastNonNullValue = DateUtils.parseDateExpressionToInt(values[index]);
                    }
                    // Previous values make null runs more compressible without changing the bitmap.
                    encoder.encode(lastNonNullValue, outputStream);
                  }
                };
            case OBJECT, ROW, UNKNOWN, VECTOR ->
                (tablet, columnIndex, encoder, outputStream) -> {
                  throw unsupportedTabletDataType(type.getTypeEnum());
                };
          };

  /**
   * Writes a tablet column in the PLAIN layout that {@code TabletEncoder} sends. The fixed-width
   * types produce the same bytes as {@code PlainEncoder} through {@link
   * #TABLET_VALUE_ENCODER_SERVICE} (big-endian; a null repeats the last non-null value, 0 before
   * the first one), but fill one buffer per column instead of making one {@code write(int)} call,
   * with its capacity check, per byte. INT32, DATE and the binary types keep their fixed-length
   * layout, because {@code PlainEncoder} writes INT32 as a var int.
   */
  private static final TypeService<TabletPlainValueWriter> TABLET_PLAIN_VALUE_WRITER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT32 ->
                (tablet, columnIndex, out) -> {
                  int[] values = (int[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  int position = reserve(out, rows, Integer.BYTES);
                  byte[] buffer = out.buffer();
                  for (int index = 0; index < rows; index++) {
                    putInt(buffer, position + index * Integer.BYTES, values[index]);
                  }
                  out.setLength(position + rows * Integer.BYTES);
                };
            case DATE ->
                (tablet, columnIndex, out) -> {
                  LocalDate[] values = (LocalDate[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  byte[] bits = nullMask(tablet, columnIndex, rows);
                  int position = reserve(out, rows, Integer.BYTES);
                  writeDates(out.buffer(), position, values, rows, bits);
                  out.setLength(position + rows * Integer.BYTES);
                };
            case INT64, TIMESTAMP ->
                (tablet, columnIndex, out) -> {
                  long[] values = (long[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  byte[] bits = nullMask(tablet, columnIndex, rows);
                  int position = reserve(out, rows, Long.BYTES);
                  writeLongs(out.buffer(), position, values, rows, bits);
                  out.setLength(position + rows * Long.BYTES);
                };
            case FLOAT ->
                (tablet, columnIndex, out) -> {
                  float[] values = (float[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  byte[] bits = nullMask(tablet, columnIndex, rows);
                  int position = reserve(out, rows, Float.BYTES);
                  writeFloats(out.buffer(), position, values, rows, bits);
                  out.setLength(position + rows * Float.BYTES);
                };
            case DOUBLE ->
                (tablet, columnIndex, out) -> {
                  double[] values = (double[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  byte[] bits = nullMask(tablet, columnIndex, rows);
                  int position = reserve(out, rows, Double.BYTES);
                  writeDoubles(out.buffer(), position, values, rows, bits);
                  out.setLength(position + rows * Double.BYTES);
                };
            case BOOLEAN ->
                (tablet, columnIndex, out) -> {
                  boolean[] values = (boolean[]) tablet.getValues()[columnIndex];
                  int rows = tablet.getRowSize();
                  byte[] bits = nullMask(tablet, columnIndex, rows);
                  int position = reserve(out, rows, Byte.BYTES);
                  writeBooleans(out.buffer(), position, values, rows, bits);
                  out.setLength(position + rows);
                };
            case TEXT, STRING, BLOB, OBJECT ->
                (tablet, columnIndex, outputStream) -> {
                  Binary[] values = (Binary[]) tablet.getValues()[columnIndex];
                  try {
                    for (int index = 0; index < tablet.getRowSize(); index++) {
                      ReadWriteIOUtils.write(
                          tablet.isNull(index, columnIndex) ? Binary.EMPTY_VALUE : values[index],
                          outputStream);
                    }
                  } catch (IOException e) {
                    throw new IllegalStateException(e);
                  }
                };
            case ROW, UNKNOWN, VECTOR ->
                (tablet, columnIndex, outputStream) -> {
                  throw unsupportedTabletDataType(type.getTypeEnum());
                };
          };

  /** Reserves {@code rows * width} bytes after the current end and returns the write position. */
  private static int reserve(TabletValueBuffer out, int rows, int width) {
    int position = out.length();
    out.ensureSize(position + rows * width);
    return position;
  }

  /**
   * The column null bitmap, or {@code null} when no row in {@code [0, rows)} is null. A writer can
   * then skip every null test; the bitmap write that follows the values keeps the original
   * column-null decision, so an all-unmarked map is still reported the same way.
   */
  private static byte[] nullMask(Tablet tablet, int columnIndex, int rows) {
    BitMap[] bitMaps = tablet.getBitMaps();
    if (bitMaps == null) {
      return null;
    }
    BitMap bitMap = bitMaps[columnIndex];
    if (bitMap == null || bitMap.isAllUnmarked(rows)) {
      return null;
    }
    return bitMap.getByteArray();
  }

  /**
   * {@link DateUtils#parseDateExpressionToInt(LocalDate)} boxes its result and validates the year
   * range on every call; most DATE values are in range, so avoid the boxing and only delegate for
   * the null/invalid cases that need its exact exception.
   */
  private static int dateToInt(LocalDate value) {
    if (value == null) {
      return DateUtils.parseDateExpressionToInt(value);
    }
    int year = value.getYear();
    if (year < 1000 || year > 9999) {
      return DateUtils.parseDateExpressionToInt(value);
    }
    return year * 10000 + value.getMonthValue() * 100 + value.getDayOfMonth();
  }

  private static void writeDates(
      byte[] buffer, int position, LocalDate[] values, int rows, byte[] bits) {
    if (bits == null) {
      for (int index = 0; index < rows; index++) {
        putInt(buffer, position + index * Integer.BYTES, dateToInt(values[index]));
      }
      return;
    }
    int index = 0;
    int full = rows & ~(Byte.SIZE - 1);
    for (; index < full; index += Byte.SIZE) {
      int marked = bits[index >>> 3] & 0xFF;
      if (marked == 0) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putInt(buffer, position + (index + bit) * Integer.BYTES, dateToInt(values[index + bit]));
        }
      } else if (marked == 0xFF) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putInt(buffer, position + (index + bit) * Integer.BYTES, 0);
        }
      } else {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          int value = (marked & (1 << bit)) == 0 ? dateToInt(values[index + bit]) : 0;
          putInt(buffer, position + (index + bit) * Integer.BYTES, value);
        }
      }
    }
    for (; index < rows; index++) {
      int value = isNull(bits, index) ? 0 : dateToInt(values[index]);
      putInt(buffer, position + index * Integer.BYTES, value);
    }
  }

  private static void writeLongs(
      byte[] buffer, int position, long[] values, int rows, byte[] bits) {
    if (bits == null) {
      ByteBuffer.wrap(buffer).position(position).asLongBuffer().put(values, 0, rows);
      return;
    }
    long last = 0;
    int index = 0;
    int full = rows & ~(Byte.SIZE - 1);
    for (; index < full; index += Byte.SIZE) {
      int marked = bits[index >>> 3] & 0xFF;
      if (marked == 0) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putLong(buffer, position + (index + bit) * Long.BYTES, values[index + bit]);
        }
        last = values[index + Byte.SIZE - 1];
      } else if (marked == 0xFF) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putLong(buffer, position + (index + bit) * Long.BYTES, last);
        }
      } else {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          if ((marked & (1 << bit)) == 0) {
            last = values[index + bit];
          }
          putLong(buffer, position + (index + bit) * Long.BYTES, last);
        }
      }
    }
    for (; index < rows; index++) {
      if (!isNull(bits, index)) {
        last = values[index];
      }
      putLong(buffer, position + index * Long.BYTES, last);
    }
  }

  private static void writeFloats(
      byte[] buffer, int position, float[] values, int rows, byte[] bits) {
    if (bits == null) {
      ByteBuffer.wrap(buffer).position(position).asFloatBuffer().put(values, 0, rows);
      for (int index = 0; index < rows; index++) {
        if (Float.isNaN(values[index])) {
          putInt(buffer, position + index * Float.BYTES, Float.floatToIntBits(values[index]));
        }
      }
      return;
    }
    float last = 0.0f;
    int index = 0;
    int full = rows & ~(Byte.SIZE - 1);
    for (; index < full; index += Byte.SIZE) {
      int marked = bits[index >>> 3] & 0xFF;
      if (marked == 0) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putInt(
              buffer,
              position + (index + bit) * Float.BYTES,
              Float.floatToIntBits(values[index + bit]));
        }
        last = values[index + Byte.SIZE - 1];
      } else if (marked == 0xFF) {
        int bitsValue = Float.floatToIntBits(last);
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putInt(buffer, position + (index + bit) * Float.BYTES, bitsValue);
        }
      } else {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          if ((marked & (1 << bit)) == 0) {
            last = values[index + bit];
          }
          putInt(buffer, position + (index + bit) * Float.BYTES, Float.floatToIntBits(last));
        }
      }
    }
    for (; index < rows; index++) {
      if (!isNull(bits, index)) {
        last = values[index];
      }
      putInt(buffer, position + index * Float.BYTES, Float.floatToIntBits(last));
    }
  }

  private static void writeDoubles(
      byte[] buffer, int position, double[] values, int rows, byte[] bits) {
    if (bits == null) {
      ByteBuffer.wrap(buffer).position(position).asDoubleBuffer().put(values, 0, rows);
      for (int index = 0; index < rows; index++) {
        if (Double.isNaN(values[index])) {
          putLong(buffer, position + index * Double.BYTES, Double.doubleToLongBits(values[index]));
        }
      }
      return;
    }
    double last = 0.0d;
    int index = 0;
    int full = rows & ~(Byte.SIZE - 1);
    for (; index < full; index += Byte.SIZE) {
      int marked = bits[index >>> 3] & 0xFF;
      if (marked == 0) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putLong(
              buffer,
              position + (index + bit) * Double.BYTES,
              Double.doubleToLongBits(values[index + bit]));
        }
        last = values[index + Byte.SIZE - 1];
      } else if (marked == 0xFF) {
        long bitsValue = Double.doubleToLongBits(last);
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          putLong(buffer, position + (index + bit) * Double.BYTES, bitsValue);
        }
      } else {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          if ((marked & (1 << bit)) == 0) {
            last = values[index + bit];
          }
          putLong(buffer, position + (index + bit) * Double.BYTES, Double.doubleToLongBits(last));
        }
      }
    }
    for (; index < rows; index++) {
      if (!isNull(bits, index)) {
        last = values[index];
      }
      putLong(buffer, position + index * Double.BYTES, Double.doubleToLongBits(last));
    }
  }

  private static void writeBooleans(
      byte[] buffer, int position, boolean[] values, int rows, byte[] bits) {
    if (bits == null) {
      for (int index = 0; index < rows; index++) {
        buffer[position + index] = (byte) (values[index] ? 1 : 0);
      }
      return;
    }
    boolean last = false;
    int index = 0;
    int full = rows & ~(Byte.SIZE - 1);
    for (; index < full; index += Byte.SIZE) {
      int marked = bits[index >>> 3] & 0xFF;
      if (marked == 0) {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          buffer[position + index + bit] = (byte) (values[index + bit] ? 1 : 0);
        }
        last = values[index + Byte.SIZE - 1];
      } else if (marked == 0xFF) {
        byte value = (byte) (last ? 1 : 0);
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          buffer[position + index + bit] = value;
        }
      } else {
        for (int bit = 0; bit < Byte.SIZE; bit++) {
          if ((marked & (1 << bit)) == 0) {
            last = values[index + bit];
          }
          buffer[position + index + bit] = (byte) (last ? 1 : 0);
        }
      }
    }
    for (; index < rows; index++) {
      if (!isNull(bits, index)) {
        last = values[index];
      }
      buffer[position + index] = (byte) (last ? 1 : 0);
    }
  }

  private static boolean isNull(byte[] bits, int index) {
    return (bits[index >>> 3] & (1 << (index & 7))) != 0;
  }

  private static final VarHandle BIG_ENDIAN_INT =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle BIG_ENDIAN_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  private static void putInt(byte[] buffer, int position, int value) {
    BIG_ENDIAN_INT.set(buffer, position, value);
  }

  private static void putLong(byte[] buffer, int position, long value) {
    BIG_ENDIAN_LONG.set(buffer, position, value);
  }

  /**
   * Bytes per row of a column in the PLAIN layout of {@link #TABLET_PLAIN_VALUE_WRITER_SERVICE}, to
   * pre-size the output. Binary types count only their length prefix, so that no values are read;
   * the stream grows for their bytes.
   */
  private static final TypeService<Integer> TABLET_PLAIN_ROW_SIZE_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN -> Byte.BYTES;
            case INT32, FLOAT, DATE -> Integer.BYTES;
            case INT64, DOUBLE, TIMESTAMP -> Long.BYTES;
            case TEXT, STRING, BLOB, OBJECT -> Integer.BYTES;
            // the writer refuses these types
            case ROW, UNKNOWN, VECTOR -> 0;
          };

  private static final TypeService<ValueListSorter> VALUE_LIST_SORTER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN ->
                (valueList, index) -> {
                  boolean[] values = (boolean[]) valueList;
                  boolean[] sortedValues = new boolean[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case INT32 ->
                (valueList, index) -> {
                  int[] values = (int[]) valueList;
                  int[] sortedValues = new int[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case DATE ->
                (valueList, index) -> {
                  LocalDate[] values = (LocalDate[]) valueList;
                  LocalDate[] sortedValues = new LocalDate[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case INT64, TIMESTAMP ->
                (valueList, index) -> {
                  long[] values = (long[]) valueList;
                  long[] sortedValues = new long[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case FLOAT ->
                (valueList, index) -> {
                  float[] values = (float[]) valueList;
                  float[] sortedValues = new float[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case DOUBLE ->
                (valueList, index) -> {
                  double[] values = (double[]) valueList;
                  double[] sortedValues = new double[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case TEXT, BLOB, STRING, OBJECT ->
                (valueList, index) -> {
                  Binary[] values = (Binary[]) valueList;
                  Binary[] sortedValues = new Binary[values.length];
                  for (int i = 0; i < index.length; i++) {
                    sortedValues[i] = values[index[i]];
                  }
                  return sortedValues;
                };
            case ROW, UNKNOWN, VECTOR ->
                (valueList, index) -> {
                  throw unsupportedValueListDataType(type.getTypeEnum());
                };
          };

  static {
    VALUE_LENGTH_CALCULATOR_SERVICE.check();
    VALUE_WRITER_SERVICE.check();
    TABLET_COLUMN_OCCUPATION_CALCULATOR_SERVICE.check();
    TABLET_VALUE_WRITER_SERVICE.check();
    TABLET_VALUE_ENCODER_SERVICE.check();
    TABLET_PLAIN_VALUE_WRITER_SERVICE.check();
    TABLET_PLAIN_ROW_SIZE_SERVICE.check();
    VALUE_LIST_SORTER_SERVICE.check();
  }

  private SessionTypeServices() {}

  static ValueLengthCalculator valueLengthCalculator(TSDataType dataType) {
    return VALUE_LENGTH_CALCULATOR_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static ValueWriter valueWriter(TSDataType dataType) {
    return VALUE_WRITER_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static TabletColumnOccupationCalculator tabletColumnOccupationCalculator(TSDataType dataType) {
    return TABLET_COLUMN_OCCUPATION_CALCULATOR_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static TabletValueWriter tabletValueWriter(TSDataType dataType) {
    return TABLET_VALUE_WRITER_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static TabletValueEncoder tabletValueEncoder(TSDataType dataType) {
    return TABLET_VALUE_ENCODER_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static TabletPlainValueWriter tabletPlainValueWriter(TSDataType dataType) {
    return TABLET_PLAIN_VALUE_WRITER_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static int tabletPlainRowSize(TSDataType dataType) {
    return TABLET_PLAIN_ROW_SIZE_SERVICE.call(Type.fromTsDataType(dataType));
  }

  static ValueListSorter valueListSorter(TSDataType dataType) {
    return VALUE_LIST_SORTER_SERVICE.call(Type.fromTsDataType(dataType));
  }

  private static byte[] getTextBytes(Object value) {
    if (value instanceof Binary binary) {
      return binary.getValues();
    }
    return ((String) value).getBytes(TSFileConfig.STRING_CHARSET);
  }

  private static IoTDBConnectionException unsupportedDataType(Object dataType) {
    return new IoTDBConnectionException(Session.MSG_UNSUPPORTED_DATA_TYPE + dataType);
  }

  private static UnSupportedDataTypeException unsupportedTabletDataType(Object dataType) {
    return new UnSupportedDataTypeException(
        String.format(SessionMessages.EXCEPTION_DATA_TYPE_ARG_NOT_SUPPORTED_31213160, dataType));
  }

  private static UnSupportedDataTypeException unsupportedValueListDataType(Object dataType) {
    return new UnSupportedDataTypeException(Session.MSG_UNSUPPORTED_DATA_TYPE + dataType);
  }

  @FunctionalInterface
  interface ValueLengthCalculator {
    int calculate(Object value) throws IoTDBConnectionException;
  }

  @FunctionalInterface
  interface ValueWriter {
    void write(Object value, ByteBuffer buffer) throws IoTDBConnectionException;
  }

  @FunctionalInterface
  interface TabletColumnOccupationCalculator {
    int calculate(Object[] values, int columnIndex, int rowSize);
  }

  @FunctionalInterface
  interface TabletValueWriter {
    void write(Tablet tablet, int columnIndex, ByteBuffer valueBuffer);
  }

  @FunctionalInterface
  interface TabletValueEncoder {
    void encode(
        Tablet tablet, int columnIndex, Encoder encoder, ByteArrayOutputStream outputStream);
  }

  @FunctionalInterface
  interface TabletPlainValueWriter {
    void write(Tablet tablet, int columnIndex, TabletValueBuffer outputStream);
  }

  @FunctionalInterface
  interface ValueListSorter {
    Object sort(Object valueList, int[] index);
  }
}
