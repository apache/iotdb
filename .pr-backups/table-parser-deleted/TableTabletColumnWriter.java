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

import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnEncoding;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.write.record.Tablet;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

/**
 * Copies the decoded columns of a {@link TablePageCursor} into a {@link Tablet}.
 *
 * <p>All the knowledge about the typed arrays of a tablet, the null bitmaps and the modifications
 * is kept here, so that the iterator that drives the parser only has to decide which tablet to
 * create.
 *
 * <p>Three ways of filling a tablet are supported:
 *
 * <ul>
 *   <li>a bulk copy, one sequential {@code arraycopy} per column, which is used whenever no row of
 *       the segment can be dropped, no matter whether the columns contain nulls;
 *   <li>a masked gather, which computes the rows that survive the modifications once and then
 *       gathers every column by those row indexes, used when a row may be dropped, i.e. when every
 *       field of a row may be deleted by the modifications;
 *   <li>a row by row copy, used for the segments whose columns cannot be copied directly, for
 *       example the run length encoded ones.
 * </ul>
 */
final class TableTabletColumnWriter {

  /** The rows of the current segment that are kept in the tablet, as page indexes. */
  private int[] keptRows = new int[0];

  /**
   * A bit per field and per row of the current segment, set if the modification deleted the cell.
   */
  private long[] deletedCells = new long[0];

  private int scratchRowCount;
  private int scratchFieldCount;

  /**
   * Resolves the copier of every column of the tablet once per tablet, so that no cell has to be
   * dispatched at writing time.
   */
  ColumnCopier[] resolveCopiers(final Tablet tablet) {
    final Object[] columnValues = tablet.getValues();
    final ColumnCopier[] copiers = new ColumnCopier[columnValues.length];
    for (int i = 0; i < columnValues.length; ++i) {
      copiers[i] = ColumnCopier.of(columnValues[i]);
    }
    return copiers;
  }

  /**
   * Appends the rows of the current segment of the cursor into the tablet.
   *
   * @return the number of page rows the cursor has to advance, which is the size of the segment
   *     even if some of its rows are dropped
   */
  int appendSegment(
      final TablePageCursor cursor,
      final Tablet tablet,
      final ColumnCopier[] copiers,
      final int deviceIdSize,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final int destRowIndex,
      final int count) {
    if (count <= 1) {
      return appendRow(cursor, tablet, copiers, deviceIdSize, hasMods, modsInfoList, destRowIndex);
    }

    if (canCopyBulk(cursor, hasMods, modsInfoList, deviceIdSize, count)) {
      appendBulkSegment(
          cursor, tablet, copiers, deviceIdSize, hasMods, modsInfoList, destRowIndex, count);
      return count;
    }

    appendMaskedSegment(cursor, tablet, copiers, deviceIdSize, modsInfoList, destRowIndex, count);
    return count;
  }

  /**
   * Fills all the rows of the device id columns at once, because the device id is identical for all
   * the rows of a tablet.
   */
  void fillDeviceIdColumns(
      final IDeviceID deviceID,
      final Tablet tablet,
      final List<TSDataType> dataTypeList,
      final int deviceIdSize) {
    final String[] deviceIdSegments = (String[]) deviceID.getSegments();
    final int maxRowNumber = tablet.getMaxRowNumber();

    int segmentIndex = 1;
    for (int totalSegments = deviceIdSegments.length;
        segmentIndex < totalSegments && segmentIndex <= deviceIdSize;
        ++segmentIndex) {
      fillDeviceIdColumn(
          tablet,
          deviceIdSize,
          dataTypeList,
          segmentIndex - 1,
          deviceIdSegments[segmentIndex],
          maxRowNumber);
    }
    // The device id columns that are not covered by the device id segments are always null
    for (; segmentIndex <= deviceIdSize; ++segmentIndex) {
      fillDeviceIdColumn(tablet, deviceIdSize, dataTypeList, segmentIndex - 1, null, maxRowNumber);
    }
  }

  /**
   * Whether the rows of the segment can be copied in bulk. A row is dropped only when all of its
   * fields are deleted by the modifications, so the rows can be copied in bulk as long as the
   * segment has a field that is never deleted in it, or as long as no field is deleted at all. Null
   * values do not prevent the bulk copy: they are marked in the bitmap of the tablet afterwards.
   */
  private static boolean canCopyBulk(
      final TablePageCursor cursor,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final int deviceIdSize,
      final int count) {
    if (cursor.times() == null) {
      // The times cannot be copied in one call
      return false;
    }

    final Column[] valueColumns = cursor.valueColumns();
    for (final Column column : valueColumns) {
      if (!isPlainArrayColumn(column)) {
        // The values cannot be copied in bulk, keep the row by row parsing
        return false;
      }
    }

    if (valueColumns.length == 0 || !hasMods) {
      return true;
    }

    final int from = cursor.currentIndex();
    final long fromTime = cursor.timeAt(from);
    final long toTime = cursor.timeAt(from + count - 1);
    for (int i = 0; i < valueColumns.length; ++i) {
      if (!hasDeletionsInSegment(modsInfoList.get(deviceIdSize + i), fromTime, toTime)) {
        // This field is filled for the whole segment, so no row of the segment can be dropped
        return true;
      }
    }
    return false;
  }

  /**
   * Copies a contiguous segment of the current page into the tablet, one bulk copy per column, so
   * that reading the page and writing the tablet are both sequential and no intermediate value is
   * created.
   */
  private static void appendBulkSegment(
      final TablePageCursor cursor,
      final Tablet tablet,
      final ColumnCopier[] copiers,
      final int deviceIdSize,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final int destRowIndex,
      final int count) {
    final int from = cursor.currentIndex();
    final long[] times = cursor.times();
    System.arraycopy(times, from, tablet.getTimestamps(), destRowIndex, count);

    final Column[] valueColumns = cursor.valueColumns();
    final Object[] tabletValues = tablet.getValues();
    final long fromTime = times[from];
    final long toTime = times[from + count - 1];

    for (int i = 0; i < valueColumns.length; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Column column = valueColumns[i];
      final Object columnValues = tabletValues[columnIndex];
      copiers[columnIndex].copyBulk(column, columnValues, from, destRowIndex, count);

      // The row indexes of the tablet may still carry the null marks of the rows dropped before
      // this segment, which are cleared before the marks of this segment are set
      clearNullMarks(tablet, columnIndex, destRowIndex, count);

      if (hasMods) {
        final ModsOperationUtil.ModsInfo modsInfo = modsInfoList.get(columnIndex);
        if (hasDeletionsInSegment(modsInfo, fromTime, toTime)) {
          for (int r = 0; r < count; ++r) {
            if (ModsOperationUtil.isDelete(times[from + r], modsInfo)) {
              markNullValue(tablet, columnValues, destRowIndex + r, columnIndex);
            }
          }
        }
      }

      if (column.mayHaveNull()) {
        for (int r = 0; r < count; ++r) {
          if (column.isNull(from + r)) {
            markNullValue(tablet, columnValues, destRowIndex + r, columnIndex);
          }
        }
      }
    }

    tablet.setRowSize(destRowIndex + count);
  }

  /**
   * Computes the rows of the segment that survive the modifications once, then gathers every column
   * by those row indexes. This path is only taken when every field of the segment has deletions, so
   * it stays a vectorized copy instead of a row by row one.
   */
  private void appendMaskedSegment(
      final TablePageCursor cursor,
      final Tablet tablet,
      final ColumnCopier[] copiers,
      final int deviceIdSize,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final int destRowIndex,
      final int count) {
    final int from = cursor.currentIndex();
    final long[] times = cursor.times();
    final Column[] valueColumns = cursor.valueColumns();
    final int fieldCount = valueColumns.length;
    final int words = (count + Long.SIZE - 1) / Long.SIZE;
    ensureScratchCapacity(fieldCount, count, words);
    Arrays.fill(deletedCells, 0, fieldCount * words, 0L);

    int keptCount = 0;
    for (int r = 0; r < count; ++r) {
      final long time = times[from + r];
      boolean hasNonDeletedField = false;
      for (int i = 0; i < fieldCount; ++i) {
        if (ModsOperationUtil.isDelete(time, modsInfoList.get(deviceIdSize + i))) {
          deletedCells[i * words + (r >>> 6)] |= 1L << r;
        } else {
          hasNonDeletedField = true;
        }
      }
      if (hasNonDeletedField) {
        keptRows[keptCount++] = from + r;
      }
    }

    if (keptCount == 0) {
      return;
    }

    final long[] timestamps = tablet.getTimestamps();
    for (int k = 0; k < keptCount; ++k) {
      timestamps[destRowIndex + k] = times[keptRows[k]];
    }

    final Object[] tabletValues = tablet.getValues();
    for (int i = 0; i < fieldCount; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Column column = valueColumns[i];
      final Object columnValues = tabletValues[columnIndex];
      copiers[columnIndex].copyGather(column, columnValues, keptRows, destRowIndex, keptCount);
      clearNullMarks(tablet, columnIndex, destRowIndex, keptCount);

      final boolean mayHaveNull = column.mayHaveNull();
      final int wordOffset = i * words;
      for (int k = 0; k < keptCount; ++k) {
        final int row = keptRows[k];
        final int relativeRow = row - from;
        if ((mayHaveNull && column.isNull(row))
            || (deletedCells[wordOffset + (relativeRow >>> 6)] & (1L << relativeRow)) != 0) {
          markNullValue(tablet, columnValues, destRowIndex + k, columnIndex);
        }
      }
    }

    tablet.setRowSize(destRowIndex + keptCount);
  }

  /**
   * Copies one row of the current page into the tablet, without creating any intermediate boxed
   * value. Used for the segments whose columns cannot be copied directly.
   */
  private static int appendRow(
      final TablePageCursor cursor,
      final Tablet tablet,
      final ColumnCopier[] copiers,
      final int deviceIdSize,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final int destRowIndex) {
    final int from = cursor.currentIndex();
    final long time = cursor.timeAt(from);
    final Column[] valueColumns = cursor.valueColumns();
    final Object[] tabletValues = tablet.getValues();

    boolean hasNonDeletedField = valueColumns.length == 0;
    for (int i = 0; i < valueColumns.length; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Column column = valueColumns[i];
      final Object columnValues = tabletValues[columnIndex];
      if (hasMods && ModsOperationUtil.isDelete(time, modsInfoList.get(columnIndex))) {
        markNullValue(tablet, columnValues, destRowIndex, columnIndex);
        continue;
      }
      hasNonDeletedField = true;

      if (column.isNull(from)) {
        markNullValue(tablet, columnValues, destRowIndex, columnIndex);
        continue;
      }

      unmarkNullValue(tablet, columnIndex, destRowIndex);
      copiers[columnIndex].copyCell(column, columnValues, from, destRowIndex);
    }

    if (hasNonDeletedField) {
      PipeTabletUtils.putTimestamp(tablet, destRowIndex, time);
    }
    return 1;
  }

  /** Whether some rows of [fromTime, toTime] are deleted by the mods of the given column. */
  private static boolean hasDeletionsInSegment(
      final ModsOperationUtil.ModsInfo modsInfo, final long fromTime, final long toTime) {
    if (modsInfo == null) {
      return false;
    }
    final List<ModEntry> mods = modsInfo.getMods();
    if (mods == null || mods.isEmpty()) {
      return false;
    }

    // The mods are sorted and disjoint, and the parser always moves forward in time, so the search
    // can start from the cursor of the mods info
    for (int i = Math.max(0, modsInfo.getCurrentIndex()); i < mods.size(); ++i) {
      if (mods.get(i).getTimeRange().getMax() < fromTime) {
        continue;
      }
      return mods.get(i).getTimeRange().getMin() <= toTime;
    }
    return false;
  }

  /**
   * Whether the underlying array of the column can be copied directly. The columns decoded by the
   * page readers are always plain array columns, of which the internal offset is 0, so the raw
   * array can be copied from the index of the page.
   */
  private static boolean isPlainArrayColumn(final Column column) {
    final ColumnEncoding encoding = column.getEncoding();
    return encoding == ColumnEncoding.INT32_ARRAY
        || encoding == ColumnEncoding.INT64_ARRAY
        || encoding == ColumnEncoding.BINARY_ARRAY
        || encoding == ColumnEncoding.BYTE_ARRAY;
  }

  private static void clearNullMarks(
      final Tablet tablet, final int columnIndex, final int rowIndex, final int count) {
    final BitMap[] bitMaps = tablet.getBitMaps();
    if (bitMaps == null || columnIndex >= bitMaps.length || bitMaps[columnIndex] == null) {
      return;
    }
    final BitMap bitMap = bitMaps[columnIndex];
    for (int index = rowIndex, rowEnd = rowIndex + count; index < rowEnd; ++index) {
      bitMap.unmark(index);
    }
  }

  private static void unmarkNullValue(
      final Tablet tablet, final int columnIndex, final int rowIndex) {
    PipeTabletUtils.unmarkNullValue(tablet, rowIndex, columnIndex);
  }

  private static void markNullValue(
      final Tablet tablet, final Object columnValues, final int rowIndex, final int columnIndex) {
    if (columnValues instanceof Binary[]) {
      // Keep the same placeholder as the row based parser for null text values
      ((Binary[]) columnValues)[rowIndex] = Binary.EMPTY_VALUE;
    }
    PipeTabletUtils.markNullValue(tablet, rowIndex, columnIndex);
  }

  private void fillDeviceIdColumn(
      final Tablet tablet,
      final int deviceIdSize,
      final List<TSDataType> dataTypeList,
      final int columnIndex,
      final String deviceIdSegment,
      final int maxRowNumber) {
    final Object columnValues = tablet.getValues()[columnIndex];
    final TSDataType dataType = dataTypeList.get(columnIndex);
    if (!(columnValues instanceof Object[])) {
      // Unexpected device id column type, keep the row by row parsing
      for (int rowIndex = 0; rowIndex < maxRowNumber; ++rowIndex) {
        fillDeviceIdValue(tablet, columnIndex, dataType, deviceIdSegment, rowIndex);
      }
      return;
    }

    final Object[] values = (Object[]) columnValues;
    if (deviceIdSegment == null) {
      if (!(values instanceof Binary[])) {
        // Unexpected device id column type, keep the row by row parsing
        for (int rowIndex = 0; rowIndex < maxRowNumber; ++rowIndex) {
          fillDeviceIdValue(tablet, columnIndex, dataType, null, rowIndex);
        }
        return;
      }
      Arrays.fill(values, 0, maxRowNumber, Binary.EMPTY_VALUE);
      for (int rowIndex = 0; rowIndex < maxRowNumber; ++rowIndex) {
        PipeTabletUtils.markNullValue(tablet, rowIndex, columnIndex);
      }
      return;
    }

    // Convert the device id segment only once, and share the value among all the rows
    PipeTabletUtils.putValue(tablet, 0, columnIndex, dataType, deviceIdSegment);
    Arrays.fill(values, 0, maxRowNumber, values[0]);
  }

  private static void fillDeviceIdValue(
      final Tablet tablet,
      final int columnIndex,
      final TSDataType dataType,
      final String deviceIdSegment,
      final int rowIndex) {
    if (deviceIdSegment == null) {
      PipeTabletUtils.putValue(tablet, rowIndex, columnIndex, dataType, Binary.EMPTY_VALUE);
      PipeTabletUtils.markNullValue(tablet, rowIndex, columnIndex);
    } else {
      PipeTabletUtils.putValue(tablet, rowIndex, columnIndex, dataType, deviceIdSegment);
    }
  }

  private void ensureScratchCapacity(final int fieldCount, final int rowCount, final int words) {
    if (scratchRowCount < rowCount || scratchFieldCount < fieldCount) {
      keptRows = new int[rowCount];
      scratchRowCount = rowCount;
      scratchFieldCount = fieldCount;
    }
    if (deletedCells.length < fieldCount * words) {
      deletedCells = new long[fieldCount * words];
    }
  }

  /** A type-specialized column copier, which replaces the per-cell dispatch of a boxed value. */
  enum ColumnCopier {
    LONG {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getLongs(), srcPos, (long[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((long[]) dst)[dstPos] = src.getLong(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final long[] target = (long[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getLong(srcIndices[i]);
        }
      }
    },
    INT {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getInts(), srcPos, (int[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((int[]) dst)[dstPos] = src.getInt(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final int[] target = (int[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getInt(srcIndices[i]);
        }
      }
    },
    FLOAT {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getFloats(), srcPos, (float[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((float[]) dst)[dstPos] = src.getFloat(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final float[] target = (float[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getFloat(srcIndices[i]);
        }
      }
    },
    DOUBLE {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getDoubles(), srcPos, (double[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((double[]) dst)[dstPos] = src.getDouble(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final double[] target = (double[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getDouble(srcIndices[i]);
        }
      }
    },
    BOOLEAN {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getBooleans(), srcPos, (boolean[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((boolean[]) dst)[dstPos] = src.getBoolean(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final boolean[] target = (boolean[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getBoolean(srcIndices[i]);
        }
      }
    },
    BINARY {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getBinaries(), srcPos, (Binary[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((Binary[]) dst)[dstPos] = src.getBinary(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final Binary[] target = (Binary[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getBinary(srcIndices[i]);
        }
      }
    },
    DATE {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        // The tablet stores dates as LocalDate, so the int encoded dates have to be converted
        final int[] dates = src.getInts();
        final LocalDate[] target = (LocalDate[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = DateUtils.parseIntToLocalDate(dates[srcPos + i]);
        }
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((LocalDate[]) dst)[dstPos] = DateUtils.parseIntToLocalDate(src.getInt(srcPos));
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final LocalDate[] target = (LocalDate[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = DateUtils.parseIntToLocalDate(src.getInt(srcIndices[i]));
        }
      }
    },
    OBJECT {
      @Override
      void copyBulk(
          final Column src, final Object dst, final int srcPos, final int dstPos, final int len) {
        System.arraycopy(src.getObjects(), srcPos, (Object[]) dst, dstPos, len);
      }

      @Override
      void copyCell(final Column src, final Object dst, final int srcPos, final int dstPos) {
        ((Object[]) dst)[dstPos] = src.getObject(srcPos);
      }

      @Override
      void copyGather(
          final Column src,
          final Object dst,
          final int[] srcIndices,
          final int dstPos,
          final int len) {
        final Object[] target = (Object[]) dst;
        for (int i = 0; i < len; ++i) {
          target[dstPos + i] = src.getObject(srcIndices[i]);
        }
      }
    };

    abstract void copyBulk(Column src, Object dst, int srcPos, int dstPos, int len);

    abstract void copyCell(Column src, Object dst, int srcPos, int dstPos);

    abstract void copyGather(Column src, Object dst, int[] srcIndices, int dstPos, int len);

    static ColumnCopier of(final Object columnValues) {
      if (columnValues instanceof long[]) {
        return LONG;
      } else if (columnValues instanceof int[]) {
        return INT;
      } else if (columnValues instanceof float[]) {
        return FLOAT;
      } else if (columnValues instanceof double[]) {
        return DOUBLE;
      } else if (columnValues instanceof boolean[]) {
        return BOOLEAN;
      } else if (columnValues instanceof Binary[]) {
        return BINARY;
      } else if (columnValues instanceof LocalDate[]) {
        return DATE;
      } else {
        return OBJECT;
      }
    }
  }
}
