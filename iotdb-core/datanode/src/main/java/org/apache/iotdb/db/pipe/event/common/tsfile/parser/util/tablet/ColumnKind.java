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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Objects;

/**
 * A type-specialized decoder that writes values straight into the tablet array, with no per-cell
 * dispatch or boxing.
 */
enum ColumnKind {
  LONG {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final long[] target = (long[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Long.BYTES)) {
        buffer.asLongBuffer().get(target, offset, count);
        buffer.position(buffer.position() + count * Long.BYTES);
        state.position += count;
        return;
      }
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readLong(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final long[] target = (long[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readLong(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readLong(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readLong(buffer);
      }
    }
  },
  INT {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final int[] target = (int[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Integer.BYTES)) {
        buffer.asIntBuffer().get(target, offset, count);
        buffer.position(buffer.position() + count * Integer.BYTES);
        state.position += count;
        return;
      }
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readInt(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final int[] target = (int[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readInt(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readInt(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readInt(buffer);
      }
    }
  },
  FLOAT {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final float[] target = (float[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Float.BYTES)) {
        buffer.asFloatBuffer().get(target, offset, count);
        buffer.position(buffer.position() + count * Float.BYTES);
        state.position += count;
        return;
      }
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readFloat(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final float[] target = (float[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readFloat(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readFloat(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readFloat(buffer);
      }
    }
  },
  DOUBLE {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final double[] target = (double[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Double.BYTES)) {
        buffer.asDoubleBuffer().get(target, offset, count);
        buffer.position(buffer.position() + count * Double.BYTES);
        state.position += count;
        return;
      }
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readDouble(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final double[] target = (double[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readDouble(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readDouble(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readDouble(buffer);
      }
    }
  },
  BOOLEAN {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final boolean[] target = (boolean[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readBoolean(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final boolean[] target = (boolean[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readBoolean(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readBoolean(buffer);
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readBoolean(buffer);
      }
    }
  },
  BINARY {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final Binary[] target = (Binary[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = decoder.readBinary(buffer);
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final Binary[] target = (Binary[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] = decoder.readBinary(buffer);
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = decoder.readBinary(buffer);
        } else {
          target[offset + row] = Binary.EMPTY_VALUE;
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readBinary(buffer);
      }
    }

    @Override
    boolean allocatesPerCell() {
      return true;
    }
  },
  DATE {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final LocalDate[] target = (LocalDate[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int row = 0; row < count; ++row) {
        target[offset + row] = DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
      }
      state.position += count;
    }

    @Override
    void decodeMixed(
        final ValuePageState state, final Object values, final int offset, final int present) {
      final LocalDate[] target = (LocalDate[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      for (int mask = present; mask != 0; mask &= mask - 1) {
        target[offset + Integer.numberOfTrailingZeros(mask)] =
            DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
      }
    }

    @Override
    void decodePartial(
        final ValuePageState state,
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
        if (ValuePageState.isValuePresent(nullBitmap, position)) {
          target[offset + row] = DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
        } else {
          nullMarks.mark(offset + row);
        }
      }
      state.position = position;
    }

    @Override
    void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readInt(buffer);
      }
    }

    @Override
    boolean allocatesPerCell() {
      return true;
    }
  };

  abstract void decode(ValuePageState state, Object values, int offset, int count);

  final void decodeWithNulls(
      final ValuePageState state,
      final Object values,
      final int offset,
      final int count,
      final BitMap nullMarks) {
    if (count < 8) {
      decodePartial(state, values, offset, count, nullMarks);
      return;
    }
    int dest = offset;
    final int end = offset + count;
    final int prefix = (-offset) & 7;
    if (prefix != 0) {
      decodePartial(state, values, dest, prefix, nullMarks);
      dest += prefix;
    }
    final byte[] marks = nullMarks.getByteArray();
    // Normalize 32 logical rows at once even when a Tablet split shifted the source bitmap.
    while (end - dest >= Integer.SIZE) {
      int start = state.position;
      int index = start >>> 3;
      int shift = start & 7;
      int word = (int) BITMAP_WORD.get(state.nullBitmap, index);
      if (shift != 0) {
        word = (word << shift) | ((state.nullBitmap[index + 4] & 255) >>> (8 - shift));
      }
      if (word == -1) {
        decode(state, values, dest, Integer.SIZE);
      } else {
        int present = Integer.reverse(word);
        int out = dest >>> 3;
        int old = (int) TARGET_WORD.get(marks, out);
        TARGET_WORD.set(marks, out, old | ~present);
        if (this == BINARY)
          Arrays.fill((Binary[]) values, dest, dest + Integer.SIZE, Binary.EMPTY_VALUE);
        if (present != 0) decodeMixed(state, values, dest, present);
        state.position = start + Integer.SIZE;
      }
      dest += Integer.SIZE;
    }
    while (end - dest >= 8) {
      final int start = state.position;
      final int shift = start & 7;
      final int index = start >>> 3;
      int bits = state.nullBitmap[index] & 0xFF;
      if (shift != 0) {
        bits = ((bits << shift) & 255) | ((state.nullBitmap[index + 1] & 255) >>> (8 - shift));
      }
      if (bits == 0xFF) {
        decode(state, values, dest, 8);
      } else {
        // Page bits are MSB-first and denote presence; Tablet bits are LSB-first and denote nulls.
        final int present = Integer.reverse(bits) >>> 24;
        marks[dest >>> 3] |= (byte) ~present;
        if (this == BINARY) {
          Arrays.fill((Binary[]) values, dest, dest + 8, Binary.EMPTY_VALUE);
        }
        if (present != 0) {
          decodeMixed(state, values, dest, present);
        }
        // The decoder consumed only present values, but the bitmap advanced eight logical rows.
        state.position = start + 8;
      }
      dest += 8;
    }
    if (dest < end) {
      decodePartial(state, values, dest, end - dest, nullMarks);
    }
  }

  private static final VarHandle BITMAP_WORD =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle TARGET_WORD =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

  // One type dispatch per mixed word. The caller advances the logical position.
  abstract void decodeMixed(ValuePageState state, Object values, int offset, int present);

  abstract void decodePartial(
      ValuePageState state, Object values, int offset, int count, BitMap nullMarks);

  abstract void skipValues(Decoder decoder, ByteBuffer buffer, int count);

  /** Whether decoding a deleted cell allocates heap objects worth avoiding via skip-and-null. */
  boolean allocatesPerCell() {
    return false;
  }

  /** Advances {@code count} logical rows by skipping only their present encoded values. */
  final void skip(final ValuePageState state, final int count) {
    if (count <= 0) {
      return;
    }
    final int present = state.countPresent(state.position, state.position + count);
    state.position += count;
    if (present > 0) {
      skipValues(state.decoder, state.buffer, present);
    }
  }

  private static boolean canBulkDecode(
      final Decoder decoder, final ByteBuffer buffer, final int count, final int elementBytes) {
    return count >= 8
        && decoder.getType() == TSEncoding.PLAIN
        && buffer.remaining() >= (long) count * elementBytes;
  }

  // The arch rule forbids switching on TSDataType outside TypeService.
  private static final TypeService<ColumnKind> SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case INT64, TIMESTAMP -> LONG;
            case INT32 -> INT;
            case FLOAT -> FLOAT;
            case DOUBLE -> DOUBLE;
            case BOOLEAN -> BOOLEAN;
            case DATE -> DATE;
            case TEXT, STRING, BLOB, OBJECT -> BINARY;
            // A tablet has no cell for these types, and decoding them as binary would give
            // the receiver bytes it cannot insert.
            case VECTOR, ROW, UNKNOWN ->
                throw new UnsupportedOperationException(
                    String.format(
                        DataNodeQueryMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_751BF348,
                        type.getTypeEnum()));
          };

  static ColumnKind of(final TSDataType dataType) {
    Objects.requireNonNull(dataType, "Column dataType must not be null");
    return SERVICE.call(Type.fromTsDataType(dataType));
  }
}
