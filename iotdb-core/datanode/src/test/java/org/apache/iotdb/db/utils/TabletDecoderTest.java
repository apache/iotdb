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
package org.apache.iotdb.db.utils;

import org.apache.iotdb.db.i18n.DataNodeMiscMessages;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

public class TabletDecoderTest {

  // A compressed block declaring more output than the decoder budget is rejected.
  @Test
  public void testDecodeCompressedTabletRejectsOversizedUncompressedLength() {
    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.SNAPPY,
            new TSDataType[] {TSDataType.INT64},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1,
            Long.BYTES * 16);
    ByteBuffer compressedBuffer =
        ByteBuffer.allocate(2 * Integer.BYTES).putInt(0).putInt(Integer.MAX_VALUE).flip();

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> decoder.decodeTime(compressedBuffer));
    assertEquals(
        String.format(
            DataNodeMiscMessages
                .EXCEPTION_INVALID_TABLET_UNCOMPRESSED_LENGTH_ARG_MAXIMUM_ALLOWED_ARG_59F6680B,
            Integer.MAX_VALUE,
            Long.BYTES * 16),
        exception.getMessage());
  }

  // The budget counts the larger of decompressed bytes and decoded allocations.
  @Test
  public void testDecodeCompressedTabletSharesDecodedSizeBudget() throws Exception {
    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.SNAPPY,
            new TSDataType[] {TSDataType.INT64},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1,
            72);

    assertArrayEquals(
        new long[] {1L},
        decoder.decodeTime(
            createCompressedBuffer(ByteBuffer.allocate(Long.BYTES).putLong(1L).array())));

    ByteBuffer valueBuffer = ByteBuffer.allocate(10).putLong(2L).putShort((short) 3);
    Pair<Object[], ByteBuffer> decodedValues =
        decoder.decodeValues(createCompressedBuffer(valueBuffer.array()));
    assertArrayEquals(new long[] {2L}, (long[]) decodedValues.left[0]);

    TabletDecoder insufficientBudgetDecoder =
        new TabletDecoder(
            CompressionType.SNAPPY,
            new TSDataType[] {TSDataType.INT64},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1,
            71);
    insufficientBudgetDecoder.decodeTime(
        createCompressedBuffer(ByteBuffer.allocate(Long.BYTES).putLong(1L).array()));
    assertThrows(
        IllegalArgumentException.class,
        () -> insufficientBudgetDecoder.decodeValues(createCompressedBuffer(valueBuffer.array())));
  }

  // The decoded Binary column and timestamps are charged together, independent of compressed size.
  @Test
  public void testDecodeCompressedTabletAccountsForCopiedBinaryValues() throws Exception {
    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.SNAPPY,
            new TSDataType[] {TSDataType.TEXT},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1,
            219);

    decoder.decodeTime(createCompressedBuffer(ByteBuffer.allocate(Long.BYTES).putLong(1L).array()));

    ByteBuffer valueBuffer = ByteBuffer.allocate(Integer.BYTES + 100);
    valueBuffer.putInt(100).put(new byte[100]).flip();
    ByteBuffer compressedValues = createCompressedBuffer(valueBuffer.array());

    assertThrows(IllegalArgumentException.class, () -> decoder.decodeValues(compressedValues));

    TabletDecoder exactBudgetDecoder =
        new TabletDecoder(
            CompressionType.SNAPPY,
            new TSDataType[] {TSDataType.TEXT},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1,
            220);
    exactBudgetDecoder.decodeTime(
        createCompressedBuffer(ByteBuffer.allocate(Long.BYTES).putLong(1L).array()));
    Pair<Object[], ByteBuffer> result =
        exactBudgetDecoder.decodeValues(createCompressedBuffer(valueBuffer.array()));

    assertEquals(100, ((Binary[]) result.left[0])[0].getLength());
  }

  // A binary fast-path column and an encoded numeric column share the output allocation budget.
  @Test
  public void testDecodeMixedBinaryAndEncodedValuesUsesColumnAllocationBudget() throws IOException {
    ByteArrayOutputStream encodedInt64 = new ByteArrayOutputStream();
    Encoder int64Encoder =
        TSEncodingBuilder.getEncodingBuilder(TSEncoding.RLE).getEncoder(TSDataType.INT64);
    int64Encoder.encode(7L, encodedInt64);
    int64Encoder.flush(encodedInt64);

    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.UNCOMPRESSED,
            new TSDataType[] {TSDataType.TEXT, TSDataType.INT64},
            Arrays.asList(TSEncoding.PLAIN, TSEncoding.PLAIN, TSEncoding.RLE),
            1,
            153);
    decoder.decodeTime(ByteBuffer.allocate(Long.BYTES).putLong(1L).flip());
    ByteBuffer values =
        ByteBuffer.allocate(Integer.BYTES + 1 + encodedInt64.size())
            .putInt(1)
            .put((byte) 'a')
            .put(encodedInt64.toByteArray())
            .flip();

    Pair<Object[], ByteBuffer> result = decoder.decodeValues(values);

    assertEquals(1, ((Binary[]) result.left[0])[0].getLength());
    assertArrayEquals(new long[] {7L}, (long[]) result.left[1]);
  }

  private static ByteBuffer createCompressedBuffer(byte[] uncompressed) throws Exception {
    byte[] compressed = ICompressor.getCompressor(CompressionType.SNAPPY).compress(uncompressed);
    return ByteBuffer.allocate(compressed.length + Integer.BYTES)
        .put(compressed)
        .putInt(uncompressed.length)
        .flip();
  }

  @Test
  public void testDecodeUncompressedPlainTablet() {
    TSDataType[] dataTypes = {
      TSDataType.BOOLEAN,
      TSDataType.INT32,
      TSDataType.INT64,
      TSDataType.FLOAT,
      TSDataType.DOUBLE,
      TSDataType.TEXT
    };
    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.UNCOMPRESSED,
            dataTypes,
            Collections.nCopies(dataTypes.length + 1, TSEncoding.PLAIN),
            2);

    ByteBuffer timeBuffer = ByteBuffer.allocate(2 * Long.BYTES);
    timeBuffer.putLong(1L).putLong(2L).flip();
    assertArrayEquals(new long[] {1L, 2L}, decoder.decodeTime(timeBuffer));
    assertFalse(timeBuffer.hasRemaining());

    ByteBuffer valueBuffer = ByteBuffer.allocate(128);
    valueBuffer.put((byte) 1).put((byte) 0);
    valueBuffer.putInt(3).putInt(4);
    valueBuffer.putLong(5L).putLong(6L);
    valueBuffer.putFloat(7.0F).putFloat(8.0F);
    valueBuffer.putDouble(9.0D).putDouble(10.0D);
    valueBuffer.putInt(1).put((byte) 'a').putInt(1).put((byte) 'b');
    valueBuffer.flip();

    Pair<Object[], ByteBuffer> result = decoder.decodeValues(valueBuffer);

    assertArrayEquals(new boolean[] {true, false}, (boolean[]) result.left[0]);
    assertArrayEquals(new int[] {3, 4}, (int[]) result.left[1]);
    assertArrayEquals(new long[] {5L, 6L}, (long[]) result.left[2]);
    assertArrayEquals(new float[] {7.0F, 8.0F}, (float[]) result.left[3], 0.0F);
    assertArrayEquals(new double[] {9.0D, 10.0D}, (double[]) result.left[4], 0.0D);
    assertArrayEquals(
        new Binary[] {new Binary(new byte[] {'a'}), new Binary(new byte[] {'b'})},
        (Binary[]) result.left[5]);
    assertEquals(valueBuffer, result.right);
    assertFalse(result.right.hasRemaining());
  }

  @Test
  public void testDecodeUncompressedPlainBinaryPreservesByteOrderDuringValidation() {
    TabletDecoder decoder =
        new TabletDecoder(
            CompressionType.UNCOMPRESSED,
            new TSDataType[] {TSDataType.TEXT},
            Collections.nCopies(2, TSEncoding.PLAIN),
            1);
    Binary expected = new Binary(new byte[] {'v', 'a', 'l', 'u', 'e'});
    ByteBuffer values =
        ByteBuffer.allocate(Integer.BYTES + expected.getLength())
            .order(ByteOrder.LITTLE_ENDIAN)
            .putInt(expected.getLength())
            .put(expected.getValues())
            .flip();

    Pair<Object[], ByteBuffer> result = decoder.decodeValues(values);

    assertArrayEquals(new Binary[] {expected}, (Binary[]) result.left[0]);
  }
}
