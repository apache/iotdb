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

import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;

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
