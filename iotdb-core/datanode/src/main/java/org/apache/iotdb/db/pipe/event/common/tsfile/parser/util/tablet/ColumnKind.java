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
import org.apache.tsfile.encoding.decoder.PlainDecoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.BufferUnderflowException;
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
  LONG(Long.BYTES) {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final long[] target = (long[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Long.BYTES)) {
        readLongs(buffer, target, offset, count);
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
      if (isHeapBigEndianPlain(decoder, buffer)) {
        final int neededBytes = Integer.bitCount(present) * Long.BYTES;
        if (buffer.remaining() >= neededBytes) {
          final byte[] bytes = buffer.array();
          final int startPosition = buffer.position();
          int byteOffset = buffer.arrayOffset() + startPosition;
          for (int mask = present; mask != 0; mask &= mask - 1) {
            target[offset + Integer.numberOfTrailingZeros(mask)] =
                (long) PLAIN_LONG.get(bytes, byteOffset);
            byteOffset += Long.BYTES;
          }
          buffer.position(startPosition + neededBytes);
          return;
        }
      }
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readLong(buffer);
      }
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsLong(state.decoder.readLong(state.buffer), dataType);
    }
  },
  INT {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final int[] target = (int[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      // PLAIN INT32 and DATE are signed varints, even when enough bytes remain for an int view.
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readInt(buffer);
      }
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsInt(state.decoder.readInt(state.buffer), dataType);
    }
  },
  FLOAT(Float.BYTES) {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final float[] target = (float[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Float.BYTES)) {
        readFloats(buffer, target, offset, count);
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
      if (isHeapBigEndianPlain(decoder, buffer)) {
        final int neededBytes = Integer.bitCount(present) * Float.BYTES;
        if (buffer.remaining() >= neededBytes) {
          final byte[] bytes = buffer.array();
          final int startPosition = buffer.position();
          int byteOffset = buffer.arrayOffset() + startPosition;
          for (int mask = present; mask != 0; mask &= mask - 1) {
            target[offset + Integer.numberOfTrailingZeros(mask)] =
                (float) PLAIN_FLOAT.get(bytes, byteOffset);
            byteOffset += Float.BYTES;
          }
          buffer.position(startPosition + neededBytes);
          return;
        }
      }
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readFloat(buffer);
      }
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsFloat(state.decoder.readFloat(state.buffer));
    }
  },
  DOUBLE(Double.BYTES) {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final double[] target = (double[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (canBulkDecode(decoder, buffer, count, Double.BYTES)) {
        readDoubles(buffer, target, offset, count);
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
      if (isHeapBigEndianPlain(decoder, buffer)) {
        final int neededBytes = Integer.bitCount(present) * Double.BYTES;
        if (buffer.remaining() >= neededBytes) {
          final byte[] bytes = buffer.array();
          final int startPosition = buffer.position();
          int byteOffset = buffer.arrayOffset() + startPosition;
          for (int mask = present; mask != 0; mask &= mask - 1) {
            target[offset + Integer.numberOfTrailingZeros(mask)] =
                (double) PLAIN_DOUBLE.get(bytes, byteOffset);
            byteOffset += Double.BYTES;
          }
          buffer.position(startPosition + neededBytes);
          return;
        }
      }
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readDouble(buffer);
      }
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsDouble(state.decoder.readDouble(state.buffer));
    }
  },
  BOOLEAN(1) {
    @Override
    void decode(
        final ValuePageState state, final Object values, final int offset, final int count) {
      final boolean[] target = (boolean[]) values;
      final Decoder decoder = state.decoder;
      final ByteBuffer buffer = state.buffer;
      if (decoder.getClass() == PlainDecoder.class
          && buffer.hasArray()
          && buffer.remaining() >= count) {
        final byte[] bytes = buffer.array();
        final int startPosition = buffer.position();
        final int base = buffer.arrayOffset() + startPosition;
        for (int row = 0; row < count; ++row) {
          target[offset + row] = bytes[base + row] != 0;
        }
        buffer.position(startPosition + count);
        state.position += count;
        return;
      }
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
      if (decoder.getClass() == PlainDecoder.class && buffer.hasArray()) {
        final int neededBytes = Integer.bitCount(present);
        if (buffer.remaining() >= neededBytes) {
          final byte[] bytes = buffer.array();
          final int startPosition = buffer.position();
          int byteOffset = buffer.arrayOffset() + startPosition;
          for (int mask = present; mask != 0; mask &= mask - 1) {
            target[offset + Integer.numberOfTrailingZeros(mask)] = bytes[byteOffset++] != 0;
          }
          buffer.position(startPosition + neededBytes);
          return;
        }
      }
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readBoolean(buffer);
      }
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsBoolean(state.decoder.readBoolean(state.buffer));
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      if (decoder.getClass() == PlainDecoder.class) {
        for (int row = 0; row < count; ++row) {
          final int length = decoder.readInt(buffer);
          if (length < 0 || length > buffer.remaining()) {
            throw new BufferUnderflowException();
          }
          buffer.position(buffer.position() + length);
        }
        return;
      }
      for (int row = 0; row < count; ++row) {
        decoder.readBinary(buffer);
      }
    }

    @Override
    boolean allocatesPerCell() {
      return true;
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsBinary(state.decoder.readBinary(state.buffer), dataType);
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
    void skipEncoded(final Decoder decoder, final ByteBuffer buffer, final int count) {
      for (int row = 0; row < count; ++row) {
        decoder.readInt(buffer);
      }
    }

    @Override
    boolean allocatesPerCell() {
      return true;
    }

    @Override
    TsPrimitiveType readVariantValue(final ValuePageState state, final TSDataType dataType) {
      return new TsPrimitiveType.TsInt(state.decoder.readInt(state.buffer), TSDataType.DATE);
    }
  };

  private final int plainWidth;

  ColumnKind() {
    this(0);
  }

  ColumnKind(final int plainWidth) {
    this.plainWidth = plainWidth;
  }

  abstract void decode(ValuePageState state, Object values, int offset, int count);

  abstract TsPrimitiveType readVariantValue(ValuePageState state, TSDataType dataType);

  void decodeVariant(
      final ValuePageState state,
      final Object values,
      final int offset,
      final int count,
      final TSDataType valueDataType,
      final BitMap nullMarks) {
    final VariantArray target = (VariantArray) values;
    final byte[] nullBitmap = state.nullBitmap;
    int position = state.position;
    for (int row = 0; row < count; ++row, ++position) {
      if (!state.hasNulls || ValuePageState.isValuePresent(nullBitmap, position)) {
        target.setValue(offset + row, readVariantValue(state, valueDataType));
      } else {
        target.clear(offset + row);
        nullMarks.mark(offset + row);
      }
    }
    state.position = position;
  }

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
      final int start = state.position;
      final int word = bitmapWord(state.nullBitmap, start);
      if (word == -1 || word == 0) {
        int run = Integer.SIZE;
        while (end - dest - run >= Integer.SIZE
            && bitmapWord(state.nullBitmap, start + run) == word) {
          run += Integer.SIZE;
        }
        if (word == -1) {
          decode(state, values, dest, run);
        } else {
          Arrays.fill(marks, dest >>> 3, (dest + run) >>> 3, (byte) 0xFF);
          if (this == BINARY) {
            Arrays.fill((Binary[]) values, dest, dest + run, Binary.EMPTY_VALUE);
          }
          state.position += run;
        }
        dest += run;
        continue;
      }
      final int present = Integer.reverse(word);
      final int out = dest >>> 3;
      final int old = (int) TARGET_WORD.get(marks, out);
      TARGET_WORD.set(marks, out, old | ~present);
      if (this == BINARY) {
        fillMissing((Binary[]) values, dest, ~present);
      }
      decodeMixed(state, values, dest, present);
      state.position += Integer.SIZE;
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
          fillMissing((Binary[]) values, dest, ~present & 0xFF);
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

  private static int bitmapWord(final byte[] bitmap, final int start) {
    final int index = start >>> 3;
    final int shift = start & 7;
    final int word = (int) BITMAP_WORD.get(bitmap, index);
    return shift == 0 ? word : (word << shift) | ((bitmap[index + 4] & 255) >>> (8 - shift));
  }

  private static void fillMissing(final Binary[] values, final int dest, final int missing) {
    for (int mask = missing; mask != 0; mask &= mask - 1) {
      values[dest + Integer.numberOfTrailingZeros(mask)] = Binary.EMPTY_VALUE;
    }
  }

  private static boolean isHeapBigEndianPlain(final Decoder decoder, final ByteBuffer buffer) {
    return decoder.getClass() == PlainDecoder.class
        && buffer.hasArray()
        && buffer.order() == ByteOrder.BIG_ENDIAN;
  }

  private static final VarHandle PLAIN_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle PLAIN_FLOAT =
      MethodHandles.byteArrayViewVarHandle(float[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle PLAIN_DOUBLE =
      MethodHandles.byteArrayViewVarHandle(double[].class, ByteOrder.BIG_ENDIAN);

  static void readLongs(
      final ByteBuffer buffer, final long[] target, final int offset, final int count) {
    final int position = buffer.position();
    if (buffer.hasArray() && buffer.order() == ByteOrder.BIG_ENDIAN) {
      final byte[] bytes = buffer.array();
      final int base = buffer.arrayOffset() + position;
      for (int i = 0; i < count; ++i) {
        target[offset + i] = (long) PLAIN_LONG.get(bytes, base + i * Long.BYTES);
      }
    } else {
      buffer.asLongBuffer().get(target, offset, count);
    }
    buffer.position(position + count * Long.BYTES);
  }

  private static void readFloats(
      final ByteBuffer buffer, final float[] target, final int offset, final int count) {
    final int position = buffer.position();
    if (buffer.hasArray() && buffer.order() == ByteOrder.BIG_ENDIAN) {
      final byte[] bytes = buffer.array();
      final int base = buffer.arrayOffset() + position;
      for (int i = 0; i < count; ++i) {
        target[offset + i] = (float) PLAIN_FLOAT.get(bytes, base + i * Float.BYTES);
      }
    } else {
      buffer.asFloatBuffer().get(target, offset, count);
    }
    buffer.position(position + count * Float.BYTES);
  }

  private static void readDoubles(
      final ByteBuffer buffer, final double[] target, final int offset, final int count) {
    final int position = buffer.position();
    if (buffer.hasArray() && buffer.order() == ByteOrder.BIG_ENDIAN) {
      final byte[] bytes = buffer.array();
      final int base = buffer.arrayOffset() + position;
      for (int i = 0; i < count; ++i) {
        target[offset + i] = (double) PLAIN_DOUBLE.get(bytes, base + i * Double.BYTES);
      }
    } else {
      buffer.asDoubleBuffer().get(target, offset, count);
    }
    buffer.position(position + count * Double.BYTES);
  }

  private static final VarHandle BITMAP_WORD =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle TARGET_WORD =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

  // One type dispatch per mixed word. The caller advances the logical position.
  abstract void decodeMixed(ValuePageState state, Object values, int offset, int present);

  abstract void decodePartial(
      ValuePageState state, Object values, int offset, int count, BitMap nullMarks);

  abstract void skipEncoded(Decoder decoder, ByteBuffer buffer, int count);

  final void skipValues(final Decoder decoder, final ByteBuffer buffer, final int count) {
    if (count <= 0) {
      return;
    }
    if (plainWidth > 0 && decoder.getClass() == PlainDecoder.class) {
      if (count > buffer.remaining() / plainWidth) {
        throw new BufferUnderflowException();
      }
      buffer.position(buffer.position() + count * plainWidth);
    } else {
      skipEncoded(decoder, buffer, count);
    }
  }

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
    skipValues(state.decoder, state.buffer, present);
    state.position += count;
  }

  private static boolean canBulkDecode(
      final Decoder decoder, final ByteBuffer buffer, final int count, final int elementBytes) {
    return decoder.getClass() == PlainDecoder.class
        && buffer.remaining() >= (long) count * elementBytes
        && ((buffer.hasArray() && buffer.order() == ByteOrder.BIG_ENDIAN) || count >= 8);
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
            // This parser has no decoder for these types. Treating them as binary would give
            // the receiver bytes it cannot insert.
            case VECTOR, ROW, VARIANT, UNKNOWN ->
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
