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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.page.ValuePageReader;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.AlignedPageRowSelection.RowSelectionPolicy.FILTER_ALL_NULL_ROWS;
import static org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.AlignedPageRowSelection.RowSelectionPolicy.PRESERVE_ROWS;

public class AlignedPageRowSelectionTest {

  // Value deletions are applied by each ValuePageReader, so row selection does not inspect values
  // when the policy preserves all time rows.
  @Test
  public void testPreserveRowsDoesNotNeedValueBitmaps() {
    long[] timestamps = {1, 2, 3};
    AlignedPageRowSelection.Builder preserveRowsBuilder =
        AlignedPageRowSelection.builder(timestamps, PRESERVE_ROWS);
    AlignedPageRowSelection.Result result = preserveRowsBuilder.build(null);

    Assert.assertEquals(timestamps.length, result.getKeptPointCount());
    Assert.assertNull(result.getKeepMask());
  }

  // A time deletion removes an otherwise live row. A single surviving column keeps a sparse row.
  @Test
  public void testAllNullRowsAndTimeDeletions() {
    long[] timestamps = {10, 11, 12, 13, 14, 15};
    AlignedPageRowSelection.Builder rowSelectionBuilder =
        AlignedPageRowSelection.builder(timestamps, FILTER_ALL_NULL_ROWS);
    rowSelectionBuilder.addValuePage(bitmap(true, false, false, false, true, false));
    rowSelectionBuilder.addValuePage(bitmap(false, false, false, true, false, false));
    AlignedPageRowSelection.Result result = rowSelectionBuilder.build(time -> time == 14);

    Assert.assertEquals(2, result.getKeptPointCount());
    Assert.assertArrayEquals(
        new boolean[] {true, false, false, true, false, false}, result.getKeepMask());
  }

  // The first bit after a full byte is a live row even when its byte has unused trailing bits.
  @Test
  public void testSparseRowsAcrossBitmapByteBoundary() {
    long[] timestamps = {20, 21, 22, 23, 24, 25, 26, 27, 28};
    AlignedPageRowSelection.Builder rowSelectionBuilder =
        AlignedPageRowSelection.builder(timestamps, FILTER_ALL_NULL_ROWS);
    rowSelectionBuilder.addValuePage(bitmap(true, true, true, true, true, true, true, false, true));
    AlignedPageRowSelection.Result result = rowSelectionBuilder.build(null);

    Assert.assertEquals(8, result.getKeptPointCount());
    Assert.assertArrayEquals(
        new boolean[] {true, true, true, true, true, true, true, false, true},
        result.getKeepMask());
  }

  // Complementary column bitmaps must keep every row without allocating a row mask.
  @Test
  public void testComplementaryValueBitmapsPreserveRowsWithoutMask() {
    long[] timestamps = {30, 31, 32, 33, 34, 35, 36, 37};
    AlignedPageRowSelection.Builder rowSelectionBuilder =
        AlignedPageRowSelection.builder(timestamps, FILTER_ALL_NULL_ROWS);
    rowSelectionBuilder.addValuePage(bitmap(true, false, true, false, true, false, true, false));
    rowSelectionBuilder.addValuePage(bitmap(false, true, false, true, false, true, false, true));

    AlignedPageRowSelection.Result result = rowSelectionBuilder.build(null);

    Assert.assertEquals(timestamps.length, result.getKeptPointCount());
    Assert.assertNull(result.getKeepMask());
  }

  // A short first value page leaves trailing rows null while another column can still retain a
  // later row.
  @Test
  public void testTreeModelFiltersRowsBeyondShortValuePage() throws Exception {
    long[] timestamps = {40, 41, 42, 43, 44, 45, 46, 47, 48, 49};
    AlignedPageRowSelection.Builder rowSelectionBuilder =
        AlignedPageRowSelection.builder(timestamps, FILTER_ALL_NULL_ROWS);
    rowSelectionBuilder.addValuePage(bitmap(true, false, true));
    rowSelectionBuilder.addValuePage(
        bitmap(false, false, false, false, false, false, false, false, true, false));

    AlignedPageRowSelection.Result result = rowSelectionBuilder.build(null);
    Assert.assertEquals(3, result.getKeptPointCount());
    Assert.assertArrayEquals(
        new boolean[] {true, false, true, false, false, false, false, false, true, false},
        result.getKeepMask());

    ColumnBuilder shortPageColumnBuilder =
        Type.fromTsDataType(TSDataType.INT64).createColumnBuilder(3);
    ReadChunkAlignedSeriesCompactionExecutor.writeColumnBuilderWithNextBatch(
        valuePageReader(new long[] {10, 30}, true, false, true),
        timestamps.length,
        result.getKeepMask(),
        shortPageColumnBuilder);
    Column shortPageColumn = shortPageColumnBuilder.build();

    Assert.assertEquals(3, shortPageColumn.getPositionCount());
    Assert.assertEquals(10, shortPageColumn.getLong(0));
    Assert.assertEquals(30, shortPageColumn.getLong(1));
    Assert.assertTrue(shortPageColumn.isNull(2));
  }

  // PRESERVE_ROWS keeps every time row and fills the suffix beyond the value-page count with nulls.
  @Test
  public void testBatchedPreserveRowsAppendsNullsAfterShortValuePage() throws Exception {
    long[] timestamps = {50, 51, 52, 53, 54, 55, 56, 57, 58, 59};
    AlignedPageRowSelection.Result result =
        AlignedPageRowSelection.builder(timestamps, PRESERVE_ROWS).build(null);
    ColumnBuilder columnBuilder = Type.fromTsDataType(TSDataType.INT64).createColumnBuilder(10);

    ReadChunkAlignedSeriesCompactionExecutor.writeColumnBuilderWithNextBatch(
        valuePageReader(new long[] {10, 30}, true, false, true),
        timestamps.length,
        result.getKeepMask(),
        columnBuilder);
    Column column = columnBuilder.build();

    Assert.assertEquals(timestamps.length, result.getKeptPointCount());
    Assert.assertNull(result.getKeepMask());
    Assert.assertEquals(10, column.getPositionCount());
    Assert.assertEquals(10, column.getLong(0));
    Assert.assertTrue(column.isNull(1));
    Assert.assertEquals(30, column.getLong(2));
    Assert.assertTrue(column.isNull(3));
    Assert.assertTrue(column.isNull(4));
    Assert.assertTrue(column.isNull(9));
  }

  // Value-deletion row decoding must return null for timestamps beyond a short value page.
  @Test
  public void testValueDeletionFallbackDoesNotReadPastShortValuePage() throws Exception {
    ValuePageReader reader = valuePageReader(new long[] {10, 30}, true, false, true);
    List<Long> values = new ArrayList<>();
    for (int rowIndex = 0; rowIndex < 10; rowIndex++) {
      TsPrimitiveType value =
          ReadChunkAlignedSeriesCompactionExecutor.nextValueOrNull(reader, 60 + rowIndex, rowIndex);
      values.add(value == null ? null : value.getLong());
    }

    Assert.assertEquals(
        Arrays.asList(10L, null, 30L, null, null, null, null, null, null, null), values);
  }

  private ValuePageReader valuePageReader(long[] values, boolean... presentRows) {
    int presentValueCount = 0;
    for (boolean present : presentRows) {
      if (present) {
        presentValueCount++;
      }
    }
    ByteBuffer pageData =
        ByteBuffer.allocate(
            Integer.BYTES + (presentRows.length + 7) / 8 + presentValueCount * Long.BYTES);
    pageData.putInt(presentRows.length);
    for (int rowIndex = 0; rowIndex < presentRows.length; rowIndex++) {
      if (presentRows[rowIndex]) {
        int bitmapByteIndex = Integer.BYTES + rowIndex / 8;
        pageData.put(
            bitmapByteIndex, (byte) (pageData.get(bitmapByteIndex) | (0x80 >>> (rowIndex % 8))));
      }
    }
    pageData.position(Integer.BYTES + (presentRows.length + 7) / 8);
    for (long value : values) {
      pageData.putLong(value);
    }
    pageData.flip();
    return new ValuePageReader(
        null,
        pageData,
        TSDataType.INT64,
        Decoder.getDecoderByType(TSEncoding.PLAIN, TSDataType.INT64));
  }

  private ByteBuffer bitmap(boolean... presentRows) {
    ByteBuffer pageData = ByteBuffer.allocate(Integer.BYTES + (presentRows.length + 7) / 8);
    pageData.putInt(presentRows.length);
    for (int rowIndex = 0; rowIndex < presentRows.length; rowIndex++) {
      if (presentRows[rowIndex]) {
        int bitmapByteIndex = Integer.BYTES + rowIndex / 8;
        pageData.put(
            bitmapByteIndex, (byte) (pageData.get(bitmapByteIndex) | (0x80 >>> (rowIndex % 8))));
      }
    }
    pageData.position(Integer.BYTES + (presentRows.length + 7) / 8);
    pageData.flip();
    return AlignedPageRowSelection.getValueBitmapView(pageData);
  }
}
