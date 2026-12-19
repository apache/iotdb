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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import java.nio.ByteBuffer;
import java.time.LocalDate;

/**
 * A type specialized decoder, which replaces the per-cell dispatch of a boxed value with one loop
 * over the array of the tablet. The kind of a column is derived from its data type once, when the
 * reader is created, so that no check is needed while decoding.
 */
enum TableColumnKind {
  LONG {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final long[] target = (long[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readLong(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final long[] target = (long[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readLong(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readLong(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsLong(state.decoder.readLong(state.buffer), dataType);
    }
  },
  INT {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final int[] target = (int[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readInt(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final int[] target = (int[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readInt(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readInt(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsInt(state.decoder.readInt(state.buffer), dataType);
    }
  },
  FLOAT {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final float[] target = (float[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readFloat(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final float[] target = (float[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readFloat(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readFloat(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsFloat(state.decoder.readFloat(state.buffer));
    }
  },
  DOUBLE {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final double[] target = (double[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readDouble(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final double[] target = (double[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readDouble(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readDouble(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsDouble(state.decoder.readDouble(state.buffer));
    }
  },
  BOOLEAN {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final boolean[] target = (boolean[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readBoolean(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final boolean[] target = (boolean[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readBoolean(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readBoolean(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsBoolean(state.decoder.readBoolean(state.buffer));
    }
  },
  BINARY {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final Binary[] target = (Binary[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readBinary(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final Binary[] target = (Binary[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readBinary(buffer);
        } else {
          target[offset + row] = Binary.EMPTY_VALUE;
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readBinary(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsBinary(state.decoder.readBinary(state.buffer), dataType);
    }
  },
  DATE {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      final LocalDate[] target = (LocalDate[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
      }
      state.position += count;
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      final LocalDate[] target = (LocalDate[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          target[offset + row] = DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          decoder.readInt(buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      return new TsPrimitiveType.TsInt(state.decoder.readInt(state.buffer), TSDataType.DATE);
    }
  },
  VARIANT {
    @Override
    void decode(
        final TableValuePage state, final Object values, final int offset, final int count) {
      decodeVariant(state, values, offset, count, TSDataType.VARIANT, null);
    }

    @Override
    void decodeWithNulls(
        final TableValuePage state,
        final Object values,
        final int offset,
        final int count,
        final BitMap nullMarks) {
      decodeVariant(state, values, offset, count, TSDataType.VARIANT, nullMarks);
    }

    @Override
    void skip(final TableValuePage state, final int count) {
      final byte[] nullBitmap = state.nullBitmap;
      int position = state.position;
      for (int row = 0; row < count; ++row, ++position) {
        if (TableValuePage.isValuePresent(nullBitmap, position)) {
          state.decoder.readBinary(state.buffer);
        }
      }
      state.position = position;
    }

    @Override
    TsPrimitiveType readVariantValue(final TableValuePage state, final TSDataType dataType) {
      final Binary value = state.decoder.readBinary(state.buffer);
      return Type.fromTsDataType(TSDataType.VARIANT)
          .deserialize(ByteBuffer.wrap(value.getValues()));
    }
  };

  abstract void decode(TableValuePage state, Object values, int offset, int count);

  abstract void decodeWithNulls(
      TableValuePage state, Object values, int offset, int count, BitMap nullMarks);

  abstract void skip(TableValuePage state, int count);

  abstract TsPrimitiveType readVariantValue(TableValuePage state, TSDataType dataType);

  void decodeVariant(
      final TableValuePage state,
      final Object values,
      final int offset,
      final int count,
      final TSDataType valueDataType,
      final BitMap nullMarks) {
    final VariantArray target = (VariantArray) values;
    final byte[] nullBitmap = state.nullBitmap;
    int position = state.position;
    for (int row = 0; row < count; ++row, ++position) {
      if (!state.hasNulls || TableValuePage.isValuePresent(nullBitmap, position)) {
        target.setValue(offset + row, readVariantValue(state, valueDataType));
      } else {
        target.clear(offset + row);
        nullMarks.mark(offset + row);
      }
    }
    state.position = position;
  }

  // The arch rule forbids switching on TSDataType outside TypeService, so the dispatch on the
  // column type goes through a TypeService, which is also exhaustive on the type enum.
  private static final TypeService<TableColumnKind> SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT64, TIMESTAMP -> LONG;
            case INT32 -> INT;
            case FLOAT -> FLOAT;
            case DOUBLE -> DOUBLE;
            case BOOLEAN -> BOOLEAN;
            case DATE -> DATE;
            case TEXT, STRING, BLOB, OBJECT -> BINARY;
            case VARIANT -> VARIANT;
            // A tablet has no cell for a vector, a row or an unknown value, and such a column
            // cannot be read as if it were binary: the receiver would get bytes that it cannot
            // insert. The column is therefore rejected instead of being decoded into a wrong
            // type
            case VECTOR, ROW, UNKNOWN ->
                throw new UnsupportedOperationException(
                    String.format(
                        DataNodeQueryMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_751BF348,
                        type.getTypeEnum()));
          };

  static TableColumnKind of(final TSDataType dataType) {
    return dataType == null ? BINARY : SERVICE.call(Type.fromTsDataType(dataType));
  }
}
