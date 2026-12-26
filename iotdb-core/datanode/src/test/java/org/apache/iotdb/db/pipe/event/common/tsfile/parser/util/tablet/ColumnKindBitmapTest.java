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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ColumnKindBitmapTest {
  @Test
  public void testAllMasksAndOffsets() {
    Decoder decoder = mock(Decoder.class);
    when(decoder.readLong(any(ByteBuffer.class)))
        .thenAnswer(call -> ((ByteBuffer) call.getArgument(0)).getLong());
    ValuePageState state = new ValuePageState();
    state.decoder = decoder;
    state.buffer = ByteBuffer.allocate(256);
    for (int mask = 0; mask < 256; mask++)
      for (int src = 0; src < 8; src++)
        for (int dest = 0; dest < 8; dest++) {
          state.nullBitmap = new byte[] {(byte) 0x95, (byte) mask, 0, (byte) 0xFF};
          state.position = src;
          state.buffer.clear();
          int count = 24;
          long[] result = new long[32];
          BitMap marks = new BitMap(32);
          marks.mark(31);
          for (int i = 0; i < count; i++)
            if (ValuePageState.isValuePresent(state.nullBitmap, src + i))
              state.buffer.putLong(i + 1);
          state.buffer.flip();
          ColumnKind.LONG.decodeWithNulls(state, result, dest, count, marks);
          assertEquals(src + count, state.position);
          assertFalse(state.buffer.hasRemaining());
          for (int j = 0; j < 32; j++) {
            boolean inside = j >= dest && j < dest + count;
            boolean valid =
                inside && ValuePageState.isValuePresent(state.nullBitmap, src + j - dest);
            assertEquals(j == 31 || inside && !valid, marks.isMarked(j));
            assertEquals(valid ? j - dest + 1 : 0, result[j]);
          }
        }
  }

  @Test
  public void testBinaryEmptyAndMixed() {
    ValuePageState state = new ValuePageState();
    state.nullBitmap = new byte[] {0, 0x42};
    state.decoder = mock(Decoder.class);
    state.buffer = ByteBuffer.allocate(0);
    Binary value = new Binary(new byte[] {1});
    when(state.decoder.readBinary(state.buffer)).thenReturn(value);
    Binary[] output = new Binary[16];
    Arrays.fill(output, value);
    BitMap marks = new BitMap(16);
    ColumnKind.BINARY.decodeWithNulls(state, output, 0, 16, marks);
    verify(state.decoder, times(2)).readBinary(state.buffer);
    for (int i = 0; i < 16; i++) {
      boolean valid = i == 9 || i == 14;
      assertEquals(!valid, marks.isMarked(i));
      assertSame(valid ? value : Binary.EMPTY_VALUE, output[i]);
    }
  }
}
