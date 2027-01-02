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

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.PendingResultFragment;
import org.apache.iotdb.service.rpc.thrift.TSQueryDataSet;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TsBlockSerde;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class QueryDataSetUtilsTest {

  private static final String BINARY_STR = "ty love zm";

  // A maximum row count with only one timestamp must fail before allocating the output array.
  @Test
  public void testReadTimesRejectsRowCountBeyondBuffer() {
    ByteBuffer timestamps = ByteBuffer.allocate(Long.BYTES);

    assertThrows(
        IllegalArgumentException.class,
        () -> QueryDataSetUtils.readTimesFromBuffer(timestamps, Integer.MAX_VALUE));
  }

  @Test
  public void testReadTimesUsesBufferOrder() {
    ByteBuffer buffer =
        ByteBuffer.allocate(2 * Long.BYTES)
            .order(ByteOrder.LITTLE_ENDIAN)
            .putLong(0x0102030405060708L)
            .putLong(-1L);
    buffer.flip();

    assertArrayEquals(
        new long[] {0x0102030405060708L, -1L}, QueryDataSetUtils.readTimesFromBuffer(buffer, 2));
    assertEquals(0, buffer.remaining());
  }

  // A maximum row count with a short value buffer must fail before allocating column arrays.
  @Test
  public void testReadTabletValuesRejectsRowCountBeyondBuffer() {
    ByteBuffer values = ByteBuffer.allocate(Long.BYTES);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            QueryDataSetUtils.readTabletValuesFromBuffer(
                values, new TSDataType[] {TSDataType.INT64}, 1, Integer.MAX_VALUE));
  }

  // A value column must fit the supplied budget while the legacy overload remains usable.
  @Test
  public void testReadTabletValuesAppliesOnlyExplicitDecodedSizeBudget() {
    ByteBuffer values = ByteBuffer.allocate(Long.BYTES).putLong(1L).flip();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            QueryDataSetUtils.readTabletValuesFromBuffer(
                values, new TSDataType[] {TSDataType.INT64}, 1, 1, Long.BYTES));
    assertArrayEquals(
        new long[] {1L},
        (long[])
            QueryDataSetUtils.readTabletValuesFromBuffer(
                values, new TSDataType[] {TSDataType.INT64}, 1, 1)[0]);
  }

  // A decompressed block and decoded output are charged by their larger size, not their sum.
  @Test
  public void testDecodedSizeBudgetUsesMaximumOfBufferAndDecodedAllocations() {
    QueryDataSetUtils.DecodedSizeBudget budget = new QueryDataSetUtils.DecodedSizeBudget(100);

    budget.consumeUncompressedBuffer(80);
    budget.consumeDecodedAllocation(70);
    assertEquals(20, budget.getRemainingSize());
    budget.consumeUncompressedBuffer(90);
    assertEquals(10, budget.getRemainingSize());
    assertThrows(IllegalArgumentException.class, () -> budget.consumeDecodedAllocation(31));
  }

  // A bitmap claiming rows beyond its available bytes must be rejected before allocation.
  @Test
  public void testReadBitMapsRejectsBitmapLargerThanBuffer() {
    ByteBuffer bitmaps = ByteBuffer.allocate(1).put((byte) 1).flip();

    assertThrows(
        IllegalArgumentException.class,
        () -> QueryDataSetUtils.readBitMapsFromBuffer(bitmaps, 1, Integer.MAX_VALUE));
  }

  // The bitmap wire format keeps a trailing byte when row count is divisible by eight.
  @Test
  public void testReadBitMapsPreservesTabletWireSizeBeforeBinaryValues() {
    int rowCount = 8;
    int bitmapSize = BitMap.getSizeOfBytes(rowCount);
    ByteBuffer bitmapsAndValues =
        ByteBuffer.allocate(1 + 2 * (1 + bitmapSize) + Integer.BYTES + 2).put((byte) 1);
    for (int i = 0; i < 2; i++) {
      bitmapsAndValues.put((byte) 1).put(new byte[bitmapSize]);
    }
    Binary expected = new Binary("ok", TSFileConfig.STRING_CHARSET);
    bitmapsAndValues.putInt(expected.getLength()).put(expected.getValues()).flip();

    assertEquals((byte) 1, bitmapsAndValues.get());
    assertTrue(QueryDataSetUtils.readBitMapsFromBuffer(bitmapsAndValues, 2, rowCount).isPresent());
    assertArrayEquals(
        new Binary[] {expected},
        (Binary[])
            QueryDataSetUtils.readTabletValuesFromBuffer(
                bitmapsAndValues, new TSDataType[] {TSDataType.TEXT}, 1, 1)[0]);
  }

  // The array-backed fast path must decode and charge exactly like the direct-buffer path,
  // including a non-zero array offset and an empty payload.
  @Test
  public void testBinaryDecodeMatchesBetweenArrayAndDirectBuffers() {
    TSDataType[] types = {TSDataType.TEXT};
    Binary[] expected = {
      new Binary("first", TSFileConfig.STRING_CHARSET),
      new Binary(new byte[0]),
      new Binary("a longer value", TSFileConfig.STRING_CHARSET),
      new Binary(new byte[16]),
      new Binary(new byte[] {1, 2, 3, 4}),
      new Binary(new byte[8])
    };
    int size = expected.length;
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(encoded);
    try {
      for (Binary value : expected) {
        out.writeInt(value.getLength());
        out.write(value.getValues());
      }
      out.flush();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    byte[] payload = encoded.toByteArray();

    int prefix = 3;
    ByteBuffer heap = ByteBuffer.allocate(prefix + payload.length);
    heap.position(prefix);
    heap.put(payload);
    heap.position(prefix);
    ByteBuffer heapView = heap.slice();

    ByteBuffer direct = ByteBuffer.allocateDirect(payload.length);
    direct.put(payload);
    direct.flip();

    QueryDataSetUtils.DecodedSizeBudget heapBudget =
        new QueryDataSetUtils.DecodedSizeBudget(1 << 20);
    QueryDataSetUtils.DecodedSizeBudget directBudget =
        new QueryDataSetUtils.DecodedSizeBudget(1 << 20);
    Binary[] fromHeap =
        (Binary[])
            QueryDataSetUtils.readTabletValuesFromBuffer(heapView, types, 1, size, heapBudget)[0];
    Binary[] fromDirect =
        (Binary[])
            QueryDataSetUtils.readTabletValuesFromBuffer(direct, types, 1, size, directBudget)[0];

    assertArrayEquals(expected, fromHeap);
    assertArrayEquals(expected, fromDirect);
    assertEquals(0, heapView.remaining());
    assertEquals(0, direct.remaining());
    assertEquals(heapBudget.getRemainingSize(), directBudget.getRemainingSize());
  }

  // Decoding records the retained cost of non-empty binary cells, matching the later cost walk.
  @Test
  public void testBinaryDecodeRecordsRetainedCosts() {
    TSDataType[] types = {TSDataType.TEXT};
    Binary[] expected = {
      new Binary("first", TSFileConfig.STRING_CHARSET),
      new Binary(new byte[0]),
      new Binary("a longer value", TSFileConfig.STRING_CHARSET),
      new Binary(new byte[16])
    };
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(encoded);
    try {
      for (Binary value : expected) {
        out.writeInt(value.getLength());
        out.write(value.getValues());
      }
      out.flush();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    ByteBuffer buffer = ByteBuffer.wrap(encoded.toByteArray());
    long[] sizes = {-1L};
    QueryDataSetUtils.DecodedSizeBudget budget = new QueryDataSetUtils.DecodedSizeBudget(1 << 20);
    Binary[] decoded =
        (Binary[])
            QueryDataSetUtils.readTabletValuesFromBuffer(
                buffer, types, 1, expected.length, budget, sizes)[0];

    assertArrayEquals(expected, decoded);
    long expectedSize = 0L;
    for (Binary value : expected) {
      if (value.getLength() > 0) {
        expectedSize += MemUtils.getBinarySize(value);
      }
    }
    assertEquals(expectedSize, sizes[0]);
  }

  // An invalid binary length is rejected before its declared byte array is allocated.
  @Test
  public void testReadTabletValuesRejectsBinaryLengthBeyondBuffer() {
    ByteBuffer values = ByteBuffer.allocate(Integer.BYTES).putInt(Integer.MAX_VALUE).flip();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            QueryDataSetUtils.readTabletValuesFromBuffer(
                values,
                new TSDataType[] {TSDataType.TEXT},
                1,
                1,
                new QueryDataSetUtils.DecodedSizeBudget(1_024)));
  }

  // Timestamps, values, and bitmaps consume one shared per-request allocation budget.
  @Test
  public void testReadBitMapsConsumesSharedDecodedSizeBudget() {
    ByteBuffer valuesAndBitMaps =
        ByteBuffer.allocate(Long.BYTES + 2).putLong(1L).put((byte) 1).put((byte) 1).flip();
    QueryDataSetUtils.DecodedSizeBudget insufficientBudget =
        new QueryDataSetUtils.DecodedSizeBudget(144);
    QueryDataSetUtils.readTimesFromBuffer(ByteBuffer.allocate(Long.BYTES), 1, insufficientBudget);
    QueryDataSetUtils.readTabletValuesFromBuffer(
        valuesAndBitMaps, new TSDataType[] {TSDataType.INT64}, 1, 1, insufficientBudget);

    assertThrows(
        IllegalArgumentException.class,
        () -> QueryDataSetUtils.readBitMapsFromBuffer(valuesAndBitMaps, 1, 1, insufficientBudget));

    QueryDataSetUtils.DecodedSizeBudget exactBudget = new QueryDataSetUtils.DecodedSizeBudget(145);
    valuesAndBitMaps.rewind();
    ByteBuffer exactBudgetBuffer = valuesAndBitMaps.duplicate();
    QueryDataSetUtils.readTimesFromBuffer(ByteBuffer.allocate(Long.BYTES), 1, exactBudget);
    QueryDataSetUtils.readTabletValuesFromBuffer(
        exactBudgetBuffer, new TSDataType[] {TSDataType.INT64}, 1, 1, exactBudget);

    assertTrue(
        QueryDataSetUtils.readBitMapsFromBuffer(exactBudgetBuffer, 1, 1, exactBudget).isPresent());
  }

  @Test
  public void testReadTabletValues() throws IOException {
    // Exercise the RPC length-prefixed binary format in both readers, including empty binaries.
    TSDataType[] dataTypes = {
      TSDataType.BOOLEAN,
      TSDataType.INT32,
      TSDataType.DATE,
      TSDataType.INT64,
      TSDataType.TIMESTAMP,
      TSDataType.FLOAT,
      TSDataType.DOUBLE,
      TSDataType.TEXT,
      TSDataType.BLOB,
      TSDataType.STRING,
      TSDataType.OBJECT
    };
    Object[] expected = {
      new boolean[] {true, false},
      new int[] {1, 2},
      new int[] {20260721, 20260722},
      new long[] {3L, 4L},
      new long[] {5L, 6L},
      new float[] {1.25F, 2.5F},
      new double[] {3.75D, 4.5D},
      new Binary[] {
        new Binary("text-1", TSFileConfig.STRING_CHARSET),
        new Binary("text-2", TSFileConfig.STRING_CHARSET)
      },
      new Binary[] {Binary.EMPTY_VALUE, new Binary(new byte[] {2})},
      new Binary[] {
        new Binary("string-1", TSFileConfig.STRING_CHARSET),
        new Binary("string-2", TSFileConfig.STRING_CHARSET)
      },
      new Binary[] {
        new Binary("object-1", TSFileConfig.STRING_CHARSET),
        new Binary("object-2", TSFileConfig.STRING_CHARSET)
      }
    };

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    try (DataOutputStream stream = new DataOutputStream(byteArrayOutputStream)) {
      for (int i = 0; i < dataTypes.length; i++) {
        if (expected[i] instanceof Binary[] binaries) {
          for (Binary binary : binaries) {
            stream.writeInt(binary.getLength());
            stream.write(binary.getValues());
          }
        } else if (expected[i] instanceof int[] integers) {
          // DATE is an integer in tablet RPC, not the LocalDate[] used by the Type API.
          for (int value : integers) {
            stream.writeInt(value);
          }
        } else {
          Type.fromTsDataType(dataTypes[i]).serializeArray(expected[i], 2, stream);
        }
      }
    }
    byte[] serializedValues = byteArrayOutputStream.toByteArray();

    ByteBuffer buffer = ByteBuffer.wrap(serializedValues);
    assertTrue(
        Arrays.deepEquals(
            expected,
            QueryDataSetUtils.readTabletValuesFromBuffer(buffer, dataTypes, dataTypes.length, 2)));
    assertFalse(buffer.hasRemaining());
    try (DataInputStream stream = new DataInputStream(new ByteArrayInputStream(serializedValues))) {
      assertTrue(
          Arrays.deepEquals(
              expected,
              QueryDataSetUtils.readTabletValuesFromStream(
                  stream, dataTypes, dataTypes.length, 2)));
      assertEquals(-1, stream.read());
    }
  }

  @Test
  public void testFixedWidthDecodeUsesBufferOrderAndRawFloatBits() {
    TSDataType[] types = {
      TSDataType.BOOLEAN,
      TSDataType.INT32,
      TSDataType.DATE,
      TSDataType.INT64,
      TSDataType.TIMESTAMP,
      TSDataType.FLOAT,
      TSDataType.DOUBLE
    };
    ByteBuffer buffer =
        ByteBuffer.allocate(2 * (1 + 4 + 4 + 8 + 8 + 4 + 8)).order(ByteOrder.LITTLE_ENDIAN);
    buffer.put((byte) 1).put((byte) 0);
    buffer.putInt(0x01020304).putInt(-7);
    buffer.putInt(20260721).putInt(20260722);
    buffer.putLong(0x0102030405060708L).putLong(-9L);
    buffer.putLong(0x1112131415161718L).putLong(-11L);
    buffer.putFloat(Float.intBitsToFloat(0x7fc00001));
    buffer.putFloat(Float.intBitsToFloat(0x7fc00002));
    buffer.putDouble(Double.longBitsToDouble(0x7ff8000000000001L));
    buffer.putDouble(Double.longBitsToDouble(0x7ff8000000000002L));
    buffer.flip();

    QueryDataSetUtils.DecodedSizeBudget budget = new QueryDataSetUtils.DecodedSizeBudget(1 << 20);
    Object[] decoded =
        QueryDataSetUtils.readTabletValuesFromBuffer(buffer, types, types.length, 2, budget);

    assertArrayEquals(new boolean[] {true, false}, (boolean[]) decoded[0]);
    assertArrayEquals(new int[] {0x01020304, -7}, (int[]) decoded[1]);
    assertArrayEquals(new int[] {20260721, 20260722}, (int[]) decoded[2]);
    assertArrayEquals(new long[] {0x0102030405060708L, -9L}, (long[]) decoded[3]);
    assertArrayEquals(new long[] {0x1112131415161718L, -11L}, (long[]) decoded[4]);
    assertEquals(0x7fc00001, Float.floatToRawIntBits(((float[]) decoded[5])[0]));
    assertEquals(0x7fc00002, Float.floatToRawIntBits(((float[]) decoded[5])[1]));
    assertEquals(0x7ff8000000000001L, Double.doubleToRawLongBits(((double[]) decoded[6])[0]));
    assertEquals(0x7ff8000000000002L, Double.doubleToRawLongBits(((double[]) decoded[6])[1]));
    assertEquals(0, buffer.remaining());
  }

  @Test
  public void testReadTabletValuesPreservesByteOrderDuringValidation() {
    Binary expected = new Binary("value", TSFileConfig.STRING_CHARSET);
    ByteBuffer values =
        ByteBuffer.allocate(Integer.BYTES + expected.getLength())
            .order(ByteOrder.LITTLE_ENDIAN)
            .putInt(expected.getLength())
            .put(expected.getValues())
            .flip();

    assertArrayEquals(
        new Binary[] {expected},
        (Binary[])
            QueryDataSetUtils.readTabletValuesFromBuffer(
                values, new TSDataType[] {TSDataType.TEXT}, 1, 1)[0]);
  }

  @Test
  public void testConvertTsBlockByFetchSize() throws IoTDBException, IOException {

    Pair<TSQueryDataSet, Boolean> res =
        QueryDataSetUtils.convertTsBlockByFetchSize(buildQueryExecution(), 10);

    compareRes(res);
  }

  @Test
  public void testConvertTsBlockListByFetchSize() throws IOException {
    TSQueryDataSet result = QueryDataSetUtils.convertTsBlockByFetchSize(List.of(buildTsBlock()));

    assertEquals(Long.BYTES * 2, result.time.limit());
    assertEquals(1L, result.time.getLong());
    assertEquals(2L, result.time.getLong());
    assertEquals(1, result.valueList.size());
    assertEquals(1, result.bitmapList.size());
    assertEquals(Byte.BYTES, result.valueList.get(0).limit());
    assertEquals((byte) 1, result.valueList.get(0).get());
    assertEquals((byte) 0x80, result.bitmapList.get(0).get());
  }

  private IQueryExecution buildQueryExecution() throws IoTDBException, IOException {
    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    Mockito.when(queryExecution.getOutputValueColumnCount()).thenReturn(6);
    TsBlock tsBlock = buildTsBlock();
    Mockito.when(queryExecution.getBatchResult())
        .thenReturn(Optional.of(tsBlock), Optional.empty());
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(Optional.of(new TsBlockSerde().serialize(tsBlock)), Optional.empty());
    return queryExecution;
  }

  private TsBlock buildTsBlock() {
    TsBlockBuilder builder =
        new TsBlockBuilder(
            Arrays.asList(
                TSDataType.BOOLEAN,
                TSDataType.INT32,
                TSDataType.INT64,
                TSDataType.FLOAT,
                TSDataType.DOUBLE,
                TSDataType.TEXT));
    builder.getTimeColumnBuilder().writeLong(1L);
    builder.getColumnBuilder(0).writeBoolean(true);
    builder.getColumnBuilder(1).writeInt(1);
    builder.getColumnBuilder(2).writeLong(1L);
    builder.getColumnBuilder(3).writeFloat(1.1f);
    builder.getColumnBuilder(4).appendNull();
    builder.getColumnBuilder(5).writeBinary(new Binary(BINARY_STR, TSFileConfig.STRING_CHARSET));
    builder.declarePosition();
    builder.getTimeColumnBuilder().writeLong(2L);
    builder.getColumnBuilder(0).appendNull();
    builder.getColumnBuilder(1).appendNull();
    builder.getColumnBuilder(2).appendNull();
    builder.getColumnBuilder(3).appendNull();
    builder.getColumnBuilder(4).writeDouble(3.14d);
    builder.getColumnBuilder(5).appendNull();
    builder.declarePosition();
    return builder.build();
  }

  private void compareRes(Pair<TSQueryDataSet, Boolean> res) {
    final double delta = 0.00001d;
    assertEquals(true, res.right);
    assertEquals(Long.BYTES * 2, res.left.time.limit());
    assertEquals(1L, res.left.time.getLong());
    assertEquals(2L, res.left.time.getLong());
    assertEquals(6, res.left.valueList.size());
    assertEquals(6, res.left.bitmapList.size());

    assertEquals(Byte.BYTES, res.left.valueList.get(0).limit());
    assertEquals(Byte.BYTES, res.left.bitmapList.get(0).limit());
    assertEquals((byte) 1, res.left.valueList.get(0).get());
    assertEquals((byte) 0x80, res.left.bitmapList.get(0).get());

    assertEquals(Integer.BYTES, res.left.valueList.get(1).limit());
    assertEquals(Byte.BYTES, res.left.bitmapList.get(1).limit());
    assertEquals(1, res.left.valueList.get(1).getInt());
    assertEquals((byte) 0x80, res.left.bitmapList.get(1).get());

    assertEquals(Long.BYTES, res.left.valueList.get(2).limit());
    assertEquals(Byte.BYTES, res.left.bitmapList.get(2).limit());
    assertEquals(1L, res.left.valueList.get(2).getLong());
    assertEquals((byte) 0x80, res.left.bitmapList.get(2).get());

    assertEquals(Float.BYTES, res.left.valueList.get(3).limit());
    assertEquals(Byte.BYTES, res.left.bitmapList.get(3).limit());
    assertEquals(1.1f, res.left.valueList.get(3).getFloat(), delta);
    assertEquals((byte) 0x80, res.left.bitmapList.get(3).get());

    assertEquals(Double.BYTES, res.left.valueList.get(4).limit());
    assertEquals(Byte.BYTES, res.left.bitmapList.get(4).limit());
    assertEquals(3.14d, res.left.valueList.get(4).getDouble(), delta);
    assertEquals((byte) 0x40, res.left.bitmapList.get(4).get());

    assertEquals(Byte.BYTES, res.left.bitmapList.get(5).limit());
    assertEquals(Integer.BYTES + 10, res.left.valueList.get(5).limit());
    assertEquals(10, res.left.valueList.get(5).getInt());
    byte[] bytes = new byte[10];
    res.left.valueList.get(5).get(bytes);
    assertEquals(BINARY_STR, new String(bytes));
    assertEquals((byte) 0x80, res.left.bitmapList.get(5).get());
  }

  @Test
  public void testConvertQueryResultByFetchSize() throws IoTDBException, IOException {

    Pair<List<ByteBuffer>, Boolean> res =
        QueryDataSetUtils.convertQueryResultByFetchSize(buildQueryExecution(), 10);

    compareTsBlock(res);
  }

  private void compareTsBlock(Pair<List<ByteBuffer>, Boolean> res) {
    final double delta = 0.00001d;

    assertEquals(true, res.right);
    assertEquals(1, res.left.size());

    TsBlockSerde serde = new TsBlockSerde();
    TsBlock tsBlock = serde.deserialize(res.left.get(0));

    assertEquals(2, tsBlock.getPositionCount());

    assertEquals(1L, tsBlock.getTimeColumn().getLong(0));
    assertEquals(2L, tsBlock.getTimeColumn().getLong(1));

    assertFalse(tsBlock.getColumn(0).isNull(0));
    assertTrue(tsBlock.getColumn(0).getBoolean(0));
    assertTrue(tsBlock.getColumn(0).isNull(1));

    assertFalse(tsBlock.getColumn(1).isNull(0));
    assertEquals(1, tsBlock.getColumn(1).getInt(0));
    assertTrue(tsBlock.getColumn(1).isNull(1));

    assertFalse(tsBlock.getColumn(2).isNull(0));
    assertEquals(1L, tsBlock.getColumn(2).getLong(0));
    assertTrue(tsBlock.getColumn(2).isNull(1));

    assertFalse(tsBlock.getColumn(3).isNull(0));
    assertEquals(1.1f, tsBlock.getColumn(3).getFloat(0), delta);
    assertTrue(tsBlock.getColumn(3).isNull(1));

    assertTrue(tsBlock.getColumn(4).isNull(0));
    assertFalse(tsBlock.getColumn(4).isNull(1));
    assertEquals(3.14d, tsBlock.getColumn(4).getDouble(1), delta);

    assertFalse(tsBlock.getColumn(5).isNull(0));
    assertEquals(
        new Binary(BINARY_STR, TSFileConfig.STRING_CHARSET), tsBlock.getColumn(5).getBinary(0));
    assertTrue(tsBlock.getColumn(5).isNull(1));
  }

  @Test
  public void testConvertQueryResultByFetchSizeWithSingleOversizedBlock()
      throws IoTDBException, IOException {
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);
    int totalLength = serialized.remaining();
    // one byte smaller than the block so that the block has to be split into two fragments
    int payloadSize = totalLength - 1;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(Optional.of(serialized.duplicate()), Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertTrue(firstChunk.hasNextOffset());
    assertTrue(firstChunk.hasTotalLength());
    assertEquals(totalLength, firstChunk.getTotalLength());
    assertEquals(payloadSize, firstChunk.getNextOffset());
    assertEquals(1, firstChunk.getQueryResult().size());
    assertEquals(payloadSize, firstChunk.getQueryResult().get(0).remaining());
    assertTrue(pendingFragment.getBlock() != null);

    QueryDataSetUtils.ResultChunk secondChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), payloadSize);
    assertTrue(secondChunk.isFinished());
    assertFalse(secondChunk.hasNextOffset());
    assertFalse(secondChunk.hasTotalLength());
    assertTrue(pendingFragment.getBlock() == null);

    TsBlock result = deserialize(firstChunk.getQueryResult().get(0), secondChunk.getQueryResult());
    assertEquals(2, result.getPositionCount());
    assertEquals(1L, result.getTimeColumn().getLong(0));
    assertEquals(2L, result.getTimeColumn().getLong(1));
  }

  @Test
  public void testConvertQueryResultByFetchSizeWithTrailingFragment()
      throws IoTDBException, IOException {
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);
    int blockSize = serialized.remaining();
    // a small block that fits into the payload, followed by the oversized block
    ByteBuffer smallBlock = serialized.duplicate();
    int payloadSize = smallBlock.remaining() + blockSize / 2;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(Optional.of(smallBlock), Optional.of(serialized.duplicate()), Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertTrue(firstChunk.hasNextOffset());
    assertEquals(2, firstChunk.getQueryResult().size());
    // the last element is the fragment of the second block
    assertEquals(blockSize / 2, firstChunk.getQueryResult().get(1).remaining());
    assertTrue(firstChunk.hasTotalLength());
    assertEquals(blockSize, firstChunk.getTotalLength());
    // the complete block is released at once, the fragmented one is released when it completes

    QueryDataSetUtils.ResultChunk secondChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), payloadSize);
    assertTrue(secondChunk.isFinished());
    assertFalse(secondChunk.hasNextOffset());
    // only the rest of the oversized block remains
    assertEquals(1, secondChunk.getQueryResult().size());
    assertEquals(blockSize - blockSize / 2, secondChunk.getQueryResult().get(0).remaining());
  }

  @Test
  public void testContinuationCompletesFragmentAndDeliversFollowingBlocks()
      throws IoTDBException, IOException {
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);
    int blockSize = serialized.remaining();
    int payloadSize = blockSize / 2;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(
            Optional.of(serialized.duplicate()),
            Optional.of(serialized.duplicate()),
            Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertEquals(payloadSize, firstChunk.getNextOffset());
    assertEquals(tsBlock.getPositionCount(), pendingFragment.getRowCount());

    // The response that completes the fragmented block continues with the following blocks while
    // the payload and the fetch size still have room, instead of ending here and costing an extra
    // round trip.
    QueryDataSetUtils.ResultChunk continuationChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), 2 * blockSize);
    assertTrue(continuationChunk.isFinished());
    assertFalse(continuationChunk.hasNextOffset());
    assertEquals(2, continuationChunk.getQueryResult().size());
    // the tail of the fragmented block comes first
    assertEquals(blockSize - payloadSize, continuationChunk.getQueryResult().get(0).remaining());
    // then the following block, delivered by the same response
    assertEquals(blockSize, continuationChunk.getQueryResult().get(1).remaining());
    assertNull(pendingFragment.getBlock());
  }

  @Test
  public void testContinuationCountsPendingRowsAgainstFetchSize()
      throws IoTDBException, IOException {
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);
    int blockSize = serialized.remaining();
    int payloadSize = blockSize / 2;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(
            Optional.of(serialized.duplicate()),
            Optional.of(serialized.duplicate()),
            Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(true, false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    // fetchSize equals the rows of one block
    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, tsBlock.getPositionCount(), 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertEquals(tsBlock.getPositionCount(), pendingFragment.getRowCount());

    // The rows of the completed block already fill the fetch size, so the continuation response
    // stops after the tail even though the payload still has room.
    QueryDataSetUtils.ResultChunk continuationChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, tsBlock.getPositionCount(), firstChunk.getNextOffset(), 2 * blockSize);
    assertFalse(continuationChunk.isFinished());
    assertFalse(continuationChunk.hasNextOffset());
    assertEquals(1, continuationChunk.getQueryResult().size());
    assertEquals(blockSize - payloadSize, continuationChunk.getQueryResult().get(0).remaining());
    assertNull(pendingFragment.getBlock());

    // The following block is delivered by the next request.
    QueryDataSetUtils.ResultChunk nextChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, tsBlock.getPositionCount(), 0, 2 * blockSize);
    assertTrue(nextChunk.isFinished());
    assertFalse(nextChunk.hasNextOffset());
    assertEquals(1, nextChunk.getQueryResult().size());
    assertEquals(blockSize, nextChunk.getQueryResult().get(0).remaining());
  }

  @Test
  public void testContinuationHoldsWholeBlockThatFitsFreshResponse()
      throws IoTDBException, IOException {
    ByteBuffer first = serializeTextBlock(64 * 1024);
    ByteBuffer second = serializeTextBlock(64 * 1024);
    ByteBuffer third = serializeTextBlock(64 * 1024);
    int blockSize = first.remaining();
    // 1.2 blocks: the first block fits with 0.2 left, so the second one is fragmented at 0.2;
    // the continuation completes it with 0.8 left, and the third block (1.0) fits into a fresh
    // payload but not into the remaining space
    int payloadSize = blockSize + blockSize / 5;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(
            Optional.of(first.duplicate()),
            Optional.of(second.duplicate()),
            Optional.of(third.duplicate()),
            Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertTrue(firstChunk.hasNextOffset());
    assertEquals(payloadSize - blockSize, firstChunk.getNextOffset());
    assertEquals(blockSize, firstChunk.getTotalLength());

    // The continuation must not fragment the third block at the remaining space: it keeps it whole
    // for the next response, which sees a fresh payload.
    QueryDataSetUtils.ResultChunk continuationChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), payloadSize);
    assertFalse(continuationChunk.isFinished());
    assertFalse(continuationChunk.hasNextOffset());
    assertEquals(1, continuationChunk.getQueryResult().size());
    assertEquals(
        blockSize - (payloadSize - blockSize),
        continuationChunk.getQueryResult().get(0).remaining());
    assertNotNull(pendingFragment.getBlock());
    assertEquals(0, pendingFragment.getNextOffset());
    assertEquals(1, pendingFragment.getRowCount());

    // The next request delivers the held block whole.
    QueryDataSetUtils.ResultChunk nextChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertTrue(nextChunk.isFinished());
    assertFalse(nextChunk.hasNextOffset());
    assertEquals(1, nextChunk.getQueryResult().size());
    assertEquals(blockSize, nextChunk.getQueryResult().get(0).remaining());
    assertNull(pendingFragment.getBlock());
  }

  @Test
  public void testResumingHeldBlockLargerThanPayloadStartsFragmentWithTotalLength()
      throws IoTDBException, IOException {
    ByteBuffer first = serializeTextBlock(96 * 1024);
    ByteBuffer second = serializeTextBlock(96 * 1024);
    int blockSize = first.remaining();
    // the payload is smaller than a block, so the second block held by the continuation starts
    // a fragment of its own in the response that resumes it; the extra bytes leave room for the
    // odd serialized size, so that the continuation does complete the first tail
    int payloadSize = blockSize / 2 + 16;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(
            Optional.of(first.duplicate()), Optional.of(second.duplicate()), Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertEquals(payloadSize, firstChunk.getNextOffset());
    assertEquals(blockSize, firstChunk.getTotalLength());

    // the continuation completes the first block and holds the second one whole
    QueryDataSetUtils.ResultChunk continuationChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), payloadSize);
    assertFalse(continuationChunk.isFinished());
    assertFalse(continuationChunk.hasNextOffset());
    assertNotNull(pendingFragment.getBlock());
    assertEquals(0, pendingFragment.getNextOffset());

    // Resuming the held block: it does not fit into the payload either, so this response starts
    // its fragment. The client has no reassembly buffer for it, so the total length is required.
    QueryDataSetUtils.ResultChunk resumedChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(resumedChunk.isFinished());
    assertTrue(resumedChunk.hasNextOffset());
    assertEquals(payloadSize, resumedChunk.getNextOffset());
    assertTrue(resumedChunk.hasTotalLength());
    assertEquals(blockSize, resumedChunk.getTotalLength());
    assertEquals(1, resumedChunk.getQueryResult().size());
    assertEquals(payloadSize, resumedChunk.getQueryResult().get(0).remaining());

    // the following continuation completes the block without repeating the total length
    QueryDataSetUtils.ResultChunk tailChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, resumedChunk.getNextOffset(), payloadSize);
    assertTrue(tailChunk.isFinished());
    assertFalse(tailChunk.hasNextOffset());
    assertEquals(blockSize - payloadSize, tailChunk.getQueryResult().get(0).remaining());
    assertNull(pendingFragment.getBlock());
  }

  @Test
  public void testOrdinaryBlocksAreNotRepeatedlySplit() throws IoTDBException, IOException {
    // the scenario from the review: two smaller blocks followed by six blocks of exactly one
    // payload, which must not make every following block a fragment
    List<ByteBuffer> blocks = new ArrayList<>();
    blocks.add(serializeTextBlock(96 * 1024));
    blocks.add(serializeTextBlock(96 * 1024));
    for (int i = 0; i < 6; i++) {
      blocks.add(serializeTextBlock(128 * 1024));
    }
    int payloadSize = blocks.get(2).remaining();
    assertTrue(blocks.get(0).remaining() < payloadSize);

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenAnswer(
            invocation ->
                blocks.isEmpty() ? Optional.empty() : Optional.of(blocks.remove(0).duplicate()));
    Mockito.when(queryExecution.hasNextResult())
        .thenAnswer(invocation -> !blocks.isEmpty() || pendingFragment.getBlock() != null);
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);

    List<QueryDataSetUtils.ResultChunk> chunks = new ArrayList<>();
    int offset = 0;
    while (true) {
      QueryDataSetUtils.ResultChunk chunk =
          QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, offset, payloadSize);
      chunks.add(chunk);
      for (ByteBuffer block : chunk.getQueryResult()) {
        assertTrue(block.remaining() <= payloadSize);
      }
      if (chunk.isFinished()) {
        break;
      }
      offset = chunk.hasNextOffset() ? chunk.getNextOffset() : 0;
    }

    // one response per block, and only the second block (which landed near the end of the first
    // response) is split, so the client reassembles exactly one block
    assertEquals(8, chunks.size());
    assertEquals(1, chunks.stream().filter(QueryDataSetUtils.ResultChunk::hasNextOffset).count());
    // the response that completes the split block does not start another one
    assertEquals(2, chunks.get(0).getQueryResult().size());
    assertEquals(1, chunks.get(1).getQueryResult().size());
    for (int i = 2; i < chunks.size(); i++) {
      assertEquals(1, chunks.get(i).getQueryResult().size());
      assertEquals(payloadSize, chunks.get(i).getQueryResult().get(0).remaining());
    }
  }

  @Test
  public void testContinuationReturnsWithoutWaitingForUnavailableBlocks()
      throws IoTDBException, IOException {
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);
    int blockSize = serialized.remaining();
    int payloadSize = blockSize / 2;

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(
            Optional.of(serialized.duplicate()),
            Optional.of(serialized.duplicate()),
            Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(true, false);

    QueryDataSetUtils.ResultChunk firstChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, payloadSize);
    assertFalse(firstChunk.isFinished());
    assertEquals(payloadSize, firstChunk.getNextOffset());

    // The next block is still being produced: the continuation must return the tail immediately
    // instead of waiting for it.
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(false);
    QueryDataSetUtils.ResultChunk continuationChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, firstChunk.getNextOffset(), 2 * blockSize);
    assertFalse(continuationChunk.isFinished());
    assertFalse(continuationChunk.hasNextOffset());
    assertEquals(1, continuationChunk.getQueryResult().size());
    assertEquals(blockSize - payloadSize, continuationChunk.getQueryResult().get(0).remaining());
    Mockito.verify(queryExecution, Mockito.times(1)).getByteBufferBatchResult();

    // The following request waits for the block and delivers it.
    Mockito.when(queryExecution.isResultAvailable()).thenReturn(true);
    QueryDataSetUtils.ResultChunk nextChunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 0, 2 * blockSize);
    assertTrue(nextChunk.isFinished());
    assertEquals(1, nextChunk.getQueryResult().size());
    assertEquals(blockSize, nextChunk.getQueryResult().get(0).remaining());
  }

  private ByteBuffer serializeTextBlock(int valueSize) throws IOException {
    byte[] value = new byte[valueSize];
    Arrays.fill(value, (byte) 'x');
    TsBlockBuilder builder = new TsBlockBuilder(Collections.singletonList(TSDataType.TEXT));
    builder.getTimeColumnBuilder().writeLong(1L);
    builder.getColumnBuilder(0).writeBinary(new Binary(value));
    builder.declarePosition();
    return new TsBlockSerde().serialize(builder.build());
  }

  @Test
  public void testEmptyBlockReleasesItsMemory() throws IoTDBException, IOException {
    TsBlock emptyTsBlock = new TsBlockBuilder(Collections.singletonList(TSDataType.INT64)).build();
    ByteBuffer emptyBlock = new TsBlockSerde().serialize(emptyTsBlock);
    TsBlock tsBlock = buildTsBlock();
    ByteBuffer serialized = new TsBlockSerde().serialize(tsBlock);

    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    Mockito.when(queryExecution.getPendingResultFragment())
        .thenReturn(new PendingResultFragment(null));
    Mockito.when(queryExecution.getByteBufferBatchResult())
        .thenReturn(Optional.of(emptyBlock), Optional.of(serialized), Optional.empty());
    Mockito.when(queryExecution.hasNextResult()).thenReturn(false);

    QueryDataSetUtils.ResultChunk chunk =
        QueryDataSetUtils.convertQueryResultByFetchSize(
            queryExecution, 10, 0, serialized.remaining());
    assertTrue(chunk.isFinished());
    assertEquals(1, chunk.getQueryResult().size());
    // the empty block and the complete block are both released immediately
  }

  @Test(expected = IllegalArgumentException.class)
  public void testConvertQueryResultByFetchSizeRejectsMismatchedOffset() throws IoTDBException {
    PendingResultFragment pendingFragment = new PendingResultFragment(null);
    pendingFragment.reset(ByteBuffer.wrap(new byte[10]), 5, 0);
    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    Mockito.when(queryExecution.getPendingResultFragment()).thenReturn(pendingFragment);

    QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 3, 8);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testConvertQueryResultByFetchSizeRejectsOffsetWithoutPendingFragment()
      throws IoTDBException {
    IQueryExecution queryExecution = Mockito.mock(IQueryExecution.class);
    Mockito.when(queryExecution.getPendingResultFragment())
        .thenReturn(new PendingResultFragment(null));

    QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, 10, 5, 8);
  }

  private TsBlock deserialize(ByteBuffer head, List<ByteBuffer> tail) {
    int size = head.remaining();
    for (ByteBuffer buffer : tail) {
      size += buffer.remaining();
    }
    ByteBuffer assembled = ByteBuffer.allocate(size);
    assembled.put(head.duplicate());
    for (ByteBuffer buffer : tail) {
      assembled.put(buffer.duplicate());
    }
    assembled.flip();
    return new TsBlockSerde().deserialize(assembled);
  }
}
