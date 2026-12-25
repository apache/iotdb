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

import org.apache.tsfile.encoding.decoder.PlainDecoder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDate;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class ColumnKindPlainTest {

  @Test
  public void testVarIntSlicesWithEnoughBytesForFixedWidth() {
    final ByteBuffer data = ByteBuffer.allocate(128);
    final int[] ints = {0, -1, 63, -64, 128, -129, Integer.MAX_VALUE, Integer.MIN_VALUE};
    ReadWriteForEncodingUtils.writeVarInt(42, data);
    for (final int value : ints) {
      ReadWriteForEncodingUtils.writeVarInt(value, data);
    }
    for (int i = 0; i < 8; i++) {
      ReadWriteForEncodingUtils.writeVarInt(Integer.MIN_VALUE, data);
    }
    final ValuePageState state = new ValuePageState();
    state.initSeries(data.flip(), new PlainDecoder(), 17);
    ColumnKind.INT.skip(state, 1);
    final int[] actual = new int[8];
    ColumnKind.INT.decode(state, actual, 0, 8);
    assertArrayEquals(ints, actual);
    ColumnKind.INT.skip(state, 8);
    assertEquals(0, data.remaining());
  }

  @Test
  public void testPlainDateSkip() {
    final ByteBuffer data = ByteBuffer.allocate(16);
    ReadWriteForEncodingUtils.writeVarInt(10101, data);
    ReadWriteForEncodingUtils.writeVarInt(20240229, data);
    final ValuePageState state = new ValuePageState();
    state.initSeries(data.flip(), new PlainDecoder(), 2);
    ColumnKind.DATE.skip(state, 1);
    final LocalDate[] dates = new LocalDate[1];
    ColumnKind.DATE.decode(state, dates, 0, 1);
    assertEquals(LocalDate.of(2024, 2, 29), dates[0]);
  }

  @Test
  public void testPlainBinarySkip() {
    final ByteBuffer data = ByteBuffer.allocate(128);
    ReadWriteForEncodingUtils.writeVarInt(80, data);
    data.put(new byte[80]);
    ReadWriteForEncodingUtils.writeVarInt(1, data);
    data.put((byte) 42);
    final ValuePageState state = new ValuePageState();
    state.initSeries(data.flip(), new PlainDecoder(), 2);
    ColumnKind.BINARY.skip(state, 1);
    final Binary[] values = new Binary[1];
    ColumnKind.BINARY.decode(state, values, 0, 1);
    assertArrayEquals(new byte[] {42}, values[0].getValues());
    assertEquals(2, state.position);
  }

  @Test
  public void testShiftedBitmapRunsAndMixedWords() {
    final int rows = 185;
    final ByteBuffer page = ByteBuffer.allocate(512);
    page.putInt(rows);
    page.position(4 + (rows + 7) / 8);
    for (int i = 0; i < rows; ++i) {
      if (i < 70 || (i >= 134 && i % 3 != 0)) {
        final int index = 4 + (i >>> 3);
        page.put(index, (byte) (page.get(index) | (128 >>> (i & 7))));
        ReadWriteForEncodingUtils.writeVarInt(1, page);
        page.put((byte) i);
      }
    }
    final ValuePageState state = new ValuePageState();
    state.initAligned(page.flip(), new PlainDecoder());
    ColumnKind.BINARY.skip(state, 1);
    final Binary[] values = new Binary[rows + 2];
    final BitMap marks = new BitMap(values.length);
    ColumnKind.BINARY.decodeWithNulls(state, values, 3, rows - 1, marks);
    for (int i = 1; i < rows; ++i) {
      final boolean present = i < 70 || (i >= 134 && i % 3 != 0);
      assertEquals(!present, marks.isMarked(i + 2));
      assertEquals(present ? new Binary(new byte[] {(byte) i}) : Binary.EMPTY_VALUE, values[i + 2]);
    }
    assertEquals(rows, state.position);
    assertEquals(0, page.remaining());
  }

  @Test
  public void testMixedHeapDecodeHonorsNonZeroBufferPosition() {
    final byte[] bitmap = {(byte) 0b1010_0101};
    final ByteBuffer data = ByteBuffer.allocate(8 * Long.BYTES + 3);
    data.position(3);
    for (int row = 0; row < 8; ++row) {
      if (ValuePageState.isValuePresent(bitmap, row)) {
        data.putLong(900L + row);
      }
    }
    data.flip().position(3);
    final ValuePageState state = new ValuePageState();
    state.nullBitmap = bitmap;
    state.buffer = data;
    state.decoder = new PlainDecoder();
    final long[] values = new long[8];
    final BitMap nulls = new BitMap(8);
    ColumnKind.LONG.decodeWithNulls(state, values, 0, 8, nulls);
    for (int row = 0; row < 8; ++row) {
      final boolean present = ValuePageState.isValuePresent(bitmap, row);
      assertEquals(!present, nulls.isMarked(row));
      assertEquals(present ? 900L + row : 0L, values[row]);
    }
    assertEquals(3 + Long.BYTES * Long.bitCount(bitmap[0] & 0xFF), data.position());
    assertEquals(8, state.position);
  }

  @Test
  public void testPlainLongMixedHeapDecoding() {
    final byte[] bitmap = {(byte) 0b1010_0101};
    final ByteBuffer data = ByteBuffer.allocate(8 * Long.BYTES);
    for (int row = 0; row < 8; ++row) {
      if (ValuePageState.isValuePresent(bitmap, row)) {
        data.putLong(100L + row);
      }
    }
    data.flip();
    final ValuePageState state = new ValuePageState();
    state.nullBitmap = bitmap;
    state.buffer = data;
    state.decoder = new PlainDecoder();
    final long[] values = new long[8];
    final BitMap nulls = new BitMap(8);
    ColumnKind.LONG.decodeWithNulls(state, values, 0, 8, nulls);
    for (int row = 0; row < 8; ++row) {
      final boolean present = ValuePageState.isValuePresent(bitmap, row);
      assertEquals(!present, nulls.isMarked(row));
      assertEquals(present ? 100L + row : 0L, values[row]);
    }
    assertEquals(8, state.position);
    assertEquals(0, data.remaining());
  }

  @Test
  public void testPlainBooleanBulkAndMixedDecoding() {
    final ByteBuffer data = ByteBuffer.allocate(32);
    for (int i = 0; i < 16; ++i) {
      data.put((byte) (i % 2));
    }
    final ValuePageState state = new ValuePageState();
    state.initSeries(data.flip(), new PlainDecoder(), 16);
    final boolean[] values = new boolean[16];
    ColumnKind.BOOLEAN.decode(state, values, 0, values.length);
    for (int i = 0; i < values.length; ++i) {
      assertEquals(i % 2 != 0, values[i]);
    }
    assertEquals(0, data.remaining());

    final byte[] bitmap = {(byte) 0b1010_0101, (byte) 0b0101_1010};
    final ByteBuffer mixedData = ByteBuffer.allocate(8);
    for (int i = 0; i < 8; ++i) {
      if (ValuePageState.isValuePresent(bitmap, i)) {
        mixedData.put((byte) (i & 1));
      }
    }
    final ValuePageState mixed = new ValuePageState();
    mixed.nullBitmap = bitmap;
    mixed.buffer = mixedData.flip();
    mixed.decoder = new PlainDecoder();
    mixed.position = 0;
    final boolean[] mixedValues = new boolean[8];
    final BitMap nulls = new BitMap(8);
    ColumnKind.BOOLEAN.decodeWithNulls(mixed, mixedValues, 0, 8, nulls);
    for (int i = 0; i < mixedValues.length; ++i) {
      final boolean present = ValuePageState.isValuePresent(bitmap, i);
      assertEquals(!present, nulls.isMarked(i));
      if (present) {
        assertEquals((i & 1) != 0, mixedValues[i]);
      }
    }
  }

  @Test
  public void testUnalignedPlainViews() {
    for (final ByteBuffer base :
        new ByteBuffer[] {ByteBuffer.allocate(256), ByteBuffer.allocateDirect(256)}) {
      for (final ByteOrder order :
          new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
        final ByteBuffer data = base.slice(7, 240).order(order);
        data.position(2);
        for (int i = 0; i < 12; ++i) {
          data.putLong(Long.MIN_VALUE + i);
        }
        data.flip().position(2);
        final long[] actual = new long[15];
        ColumnKind.readLongs(data, actual, 3, 12);
        for (int i = 0; i < 12; ++i) {
          assertEquals(Long.MIN_VALUE + i, actual[i + 3]);
        }
        assertEquals(0, data.remaining());
      }
    }
  }
}
