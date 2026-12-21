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

import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.LongPredicate;

/** Selects the aligned time rows that should be retained by a deserialized-page compaction. */
public final class AlignedPageRowSelection {

  private AlignedPageRowSelection() {}

  public static Builder builder(long[] timestamps, RowSelectionPolicy rowSelectionPolicy) {
    return new Builder(timestamps, rowSelectionPolicy);
  }

  public static ByteBuffer getValueBitmapView(ByteBuffer uncompressedValuePageData) {
    // TsFile stores the value count followed by an MSB-first null bitmap. Keep a slice of the page
    // buffer so row selection does not copy the bitmap or retain a second representation of it.
    ByteBuffer bitmapView = uncompressedValuePageData.duplicate();
    int valueCount = ReadWriteIOUtils.readInt(bitmapView);
    int bitmapSize = (valueCount + Byte.SIZE - 1) / Byte.SIZE;
    bitmapView.limit(bitmapView.position() + bitmapSize);
    return bitmapView.slice().asReadOnlyBuffer();
  }

  private static boolean isValuePresent(byte[] bitmap, int rowIndex) {
    return (bitmap[rowIndex / Byte.SIZE] & (0x80 >>> (rowIndex % Byte.SIZE))) != 0;
  }

  public static class Builder {
    private final long[] timestamps;
    private final byte[] liveValueBitmap;

    private Builder(long[] timestamps, RowSelectionPolicy rowSelectionPolicy) {
      this.timestamps = timestamps;
      liveValueBitmap =
          rowSelectionPolicy == RowSelectionPolicy.FILTER_ALL_NULL_ROWS
              ? new byte[(timestamps.length + Byte.SIZE - 1) / Byte.SIZE]
              : null;
    }

    // Value deletions are handled during row decoding, so a set bit always denotes a live value.
    void addValuePage(ByteBuffer bitmap) {
      // A shorter value page has no bitmap bits for its trailing time rows, which remain null.
      int bitmapByteCount = Math.min(liveValueBitmap.length, bitmap.remaining());
      for (int byteIndex = 0; byteIndex < bitmapByteCount; byteIndex++) {
        liveValueBitmap[byteIndex] |= bitmap.get(byteIndex);
      }
    }

    public Result build(LongPredicate timeDeleted) {
      if (timeDeleted == null && liveValueBitmap == null) {
        return new Result(null, timestamps.length);
      }
      if (timeDeleted == null && allRowsHaveLiveValues()) {
        return new Result(null, timestamps.length);
      }
      boolean[] keep = null;
      int keptPointCount = 0;
      for (int rowIndex = 0; rowIndex < timestamps.length; rowIndex++) {
        boolean timeIsDeleted = timeDeleted != null && timeDeleted.test(timestamps[rowIndex]);
        boolean allValuesAreNull =
            liveValueBitmap != null && !isValuePresent(liveValueBitmap, rowIndex);
        if (timeIsDeleted || allValuesAreNull) {
          if (keep == null) {
            // Earlier rows were retained, so mark them before leaving filtered positions false.
            keep = new boolean[timestamps.length];
            Arrays.fill(keep, 0, rowIndex, true);
          }
          continue;
        }
        if (keep != null) {
          keep[rowIndex] = true;
        }
        keptPointCount++;
      }

      return new Result(keep, keptPointCount);
    }

    private boolean allRowsHaveLiveValues() {
      for (int byteIndex = 0; byteIndex < liveValueBitmap.length; byteIndex++) {
        int firstRowIndex = byteIndex * Byte.SIZE;
        int rowsInByte = Math.min(Byte.SIZE, timestamps.length - firstRowIndex);
        int validRowsMask = (0xff << (Byte.SIZE - rowsInByte)) & 0xff;
        if ((liveValueBitmap[byteIndex] & validRowsMask) != validRowsMask) {
          return false;
        }
      }
      return true;
    }
  }

  public enum RowSelectionPolicy {
    FILTER_ALL_NULL_ROWS,
    PRESERVE_ROWS
  }

  public static class Result {
    private final boolean[] keep;
    private final int keptPointCount;

    private Result(boolean[] keep, int keptPointCount) {
      this.keep = keep;
      this.keptPointCount = keptPointCount;
    }

    public boolean[] getKeepMask() {
      return keep;
    }

    public int getKeptPointCount() {
      return keptPointCount;
    }
  }
}
