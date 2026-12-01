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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

/**
 * Reads the pages of an aligned chunk group of a table-model TsFile and decodes them straight into
 * the typed arrays of a {@link Tablet}.
 *
 * <p>Unlike a plain chunk reader, no {@code TsBlock} is materialized in between: the page body is
 * decompressed into one buffer, the null bitmap of the page is read from its head, and every value
 * is decoded by a type-specialized loop that stores it at its final position in the tablet array. A
 * value is therefore written once instead of twice, and the page sized column arrays of a {@code
 * TsBlock} are not allocated at all.
 *
 * <p>The reader also owns the time range pruning of the pages and the merging of the modifications
 * into the null marks of the tablet, so that the iterator that drives it only has to decide which
 * tablet to create.
 */
final class TableChunkDirectTabletReader implements AutoCloseable {

  /**
   * The null bitmap of a value page is written from the most significant bit, 1 meaning present.
   */
  private static final int PRESENT_BIT_MASK = 0x80;

  private final Chunk timeChunk;
  private final List<Chunk> valueChunks;
  private final List<TSDataType> fieldDataTypes;
  private final ColumnKind[] columnKinds;
  private final int fieldCount;
  private final int deviceIdSize;

  private final long startTime;
  private final long endTime;

  private final ChunkHeader timeChunkHeader;
  private final ChunkHeader[] valueChunkHeaders;
  private final EncryptParameter encryptParam;
  private final boolean singlePageChunk;
  private final List<TimeRange> timeDeleteIntervals;
  private final List<List<TimeRange>> valueDeleteIntervals;
  private final boolean hasValueDeleteIntervals;

  private final ValuePageState[] pageStates;
  private final PageHeader[] valuePageHeaders;

  /** The decoded times of the current page, reused from page to page. */
  private long[] times = new long[0];

  private int pageRowCount;
  private int cursor;
  private int endRow;
  private long currentPageRamBytes;
  private int pageIndex;

  private final boolean hasMods;
  private final List<ModsOperationUtil.ModsInfo> modsInfoList;

  /** The rows of the current segment that survive the modifications, as flags of the segment. */
  private boolean[] keptRows = new boolean[0];

  /** A bit per field and per segment row, set if the modification deleted the cell. */
  private long[] deletedCells = new long[0];

  TableChunkDirectTabletReader(
      final Chunk timeChunk,
      final List<Chunk> valueChunks,
      final List<TSDataType> fieldDataTypes,
      final int deviceIdSize,
      final long startTime,
      final long endTime,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList) {
    this.timeChunk = timeChunk;
    this.valueChunks = valueChunks;
    this.fieldDataTypes = fieldDataTypes;
    this.fieldCount = fieldDataTypes.size();
    this.deviceIdSize = deviceIdSize;
    this.startTime = startTime;
    this.endTime = endTime;
    this.hasMods = hasMods;
    this.modsInfoList = modsInfoList;

    this.timeChunkHeader = timeChunk.getHeader();
    this.singlePageChunk =
        (timeChunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
    this.encryptParam = timeChunk.getEncryptParam();
    this.timeDeleteIntervals = timeChunk.getDeleteIntervalList();

    this.valueChunkHeaders = new ChunkHeader[fieldCount];
    this.valueDeleteIntervals = new java.util.ArrayList<>(fieldCount);
    this.pageStates = new ValuePageState[fieldCount];
    this.valuePageHeaders = new PageHeader[fieldCount];
    this.columnKinds = new ColumnKind[fieldCount];
    boolean anyValueDeleteIntervals = false;
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      valueChunkHeaders[i] = valueChunk == null ? null : valueChunk.getHeader();
      final List<TimeRange> deleteIntervals =
          valueChunk == null ? null : valueChunk.getDeleteIntervalList();
      valueDeleteIntervals.add(deleteIntervals);
      anyValueDeleteIntervals |= deleteIntervals != null;
      pageStates[i] = new ValuePageState();
      columnKinds[i] = ColumnKind.of(fieldDataTypes.get(i));
    }
    this.hasValueDeleteIntervals = anyValueDeleteIntervals;
  }

  /** Whether the current page still has a row that is not parsed. */
  boolean hasCurrentRow() {
    return cursor < endRow;
  }

  /** The number of rows of the current page that are not parsed. */
  int remainingRows() {
    return endRow - cursor;
  }

  /** The memory the decoded pages of the current page group occupy. */
  long currentPageRamBytes() {
    return currentPageRamBytes;
  }

  /**
   * The uncompressed size of the variable length values of the current page, which is used to
   * estimate the memory cost of the tablet that will be built from it.
   */
  long binaryValueBytes() {
    long bytes = 0;
    for (int i = 0; i < fieldCount; ++i) {
      if (columnKinds[i] == ColumnKind.BINARY) {
        bytes += pageStates[i].valueBytes;
      }
    }
    return bytes;
  }

  /** The number of rows the current page holds, whatever the time range of the parser is. */
  int pageRowCount() {
    return pageRowCount;
  }

  /**
   * Moves to the next page that contains at least one row in {@code [startTime, endTime]}. The
   * pages that are entirely out of the range, or entirely deleted, are skipped before they are
   * decompressed, so that they cost the memory of their compressed body only.
   *
   * @return whether such a page exists
   */
  boolean loadNextPage() throws IOException {
    final ByteBuffer timeBuffer = timeChunk.getData();
    while (timeBuffer.hasRemaining()) {
      final int currentPageIndex = pageIndex++;
      final PageHeader timePageHeader =
          singlePageChunk
              ? PageHeader.deserializeFrom(timeBuffer, timeChunk.getChunkStatistic())
              : PageHeader.deserializeFrom(timeBuffer, timeChunkHeader.getDataType());

      // The header of every value page of the group is read as well, so that the page bodies of the
      // time column and of the value columns are consumed in lockstep
      for (int i = 0; i < fieldCount; ++i) {
        final Chunk valueChunk = valueChunks.get(i);
        if (valueChunk == null || !valueChunk.getData().hasRemaining()) {
          valuePageHeaders[i] = null;
          continue;
        }
        valuePageHeaders[i] =
            singlePageChunk
                ? PageHeader.deserializeFrom(valueChunk.getData(), valueChunk.getChunkStatistic())
                : PageHeader.deserializeFrom(
                    valueChunk.getData(), valueChunkHeaders[i].getDataType());
      }

      if (!isTimePageNeeded(timePageHeader)) {
        skipPageData(timePageHeader);
        clearPage();
        continue;
      }

      // The decryptor is created for the page group, exactly like the aligned chunk reader does
      final IDecryptor decryptor = IDecryptor.getDecryptor(encryptParam);
      final ByteBuffer timePageData =
          ChunkReader.deserializePageData(
              timePageHeader,
              timeBuffer,
              timeChunkHeader,
              decryptor,
              encryptParam,
              currentPageIndex);
      decodeTimes(timePageData, timePageHeader);

      final int from = firstRowAtOrAfter(startTime);
      final int to = firstRowAfter(endTime);
      if (from >= to) {
        skipValuePageData();
        clearPage();
        continue;
      }

      long ramBytes = (long) pageRowCount * Long.BYTES;
      for (int i = 0; i < fieldCount; ++i) {
        final ValuePageState state = pageStates[i];
        final PageHeader valuePageHeader = valuePageHeaders[i];
        if (valuePageHeader == null || valuePageHeader.getUncompressedSize() == 0) {
          // The column has no chunk in this group, or an empty page: every cell is null
          state.setEmpty();
          continue;
        }
        final Chunk valueChunk = valueChunks.get(i);
        if (isPageDeleted(valuePageHeader, valueDeleteIntervals.get(i))) {
          valueChunk
              .getData()
              .position(valueChunk.getData().position() + valuePageHeader.getCompressedSize());
          state.setEmpty();
          continue;
        }

        final ByteBuffer valuePageData =
            ChunkReader.deserializePageData(
                valuePageHeader,
                valueChunk.getData(),
                valueChunkHeaders[i],
                decryptor,
                encryptParam,
                currentPageIndex);
        ramBytes += valuePageData.remaining();
        state.init(valuePageData, valueChunkHeaders[i].calculateDecoderForNonTimeChunk());
        if (from > 0) {
          columnKinds[i].skip(state, from);
        }
      }

      cursor = from;
      endRow = to;
      currentPageRamBytes = ramBytes;
      return true;
    }

    clearPage();
    return false;
  }

  /**
   * Decodes the rows of the current page into the given tablet, starting at its current row.
   *
   * @param maxRows the number of rows the tablet can still hold
   */
  void fillTablet(final Tablet tablet, final int maxRows) {
    final int count = Math.min(endRow - cursor, maxRows);
    if (count <= 0) {
      return;
    }

    final int destRowIndex = tablet.getRowSize();
    if (hasMods && mayDropRows(cursor, count)) {
      fillTabletWithDroppedRows(tablet, destRowIndex, cursor, count);
    } else {
      fillTabletInBulk(tablet, destRowIndex, cursor, count);
    }
    cursor += count;
  }

  /**
   * Whether a row of the segment may be dropped, which is the case only when every field of the row
   * may be deleted by the modifications. Null values never drop a row: they are marked in the null
   * bitmap of the tablet.
   */
  private boolean mayDropRows(final int from, final int count) {
    if (fieldCount == 0 || hasValueDeleteIntervals) {
      // The rows deleted by the intervals of a value chunk are marked cell by cell, which is only
      // done by the bulk path
      return false;
    }
    final long fromTime = times[from];
    final long toTime = times[from + count - 1];
    if (hasDeletionsInRange(timeDeleteIntervals, fromTime, toTime)) {
      return true;
    }
    for (int i = 0; i < fieldCount; ++i) {
      if (!hasDeletionsInRange(modsInfoList.get(deviceIdSize + i), fromTime, toTime)) {
        // This field is complete in the segment, so no row of the segment can be dropped
        return false;
      }
    }
    return true;
  }

  /**
   * Copies a contiguous segment of the current page into the tablet, one sequential decode per
   * column, so that the values are written only once and no intermediate array is created.
   */
  private void fillTabletInBulk(
      final Tablet tablet, final int destRowIndex, final int from, final int count) {
    System.arraycopy(times, from, tablet.getTimestamps(), destRowIndex, count);

    final Object[] tabletValues = tablet.getValues();
    final long fromTime = times[from];
    final long toTime = times[from + count - 1];

    for (int i = 0; i < fieldCount; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Object columnValues = tabletValues[columnIndex];
      final ValuePageState state = pageStates[i];
      if (state.empty) {
        markRangeNull(tablet, columnValues, columnIndex, destRowIndex, count);
        continue;
      }

      final ColumnKind kind = columnKinds[i];
      if (state.hasNulls) {
        kind.decodeWithNulls(
            state, columnValues, destRowIndex, count, nullMarks(tablet, columnIndex));
      } else {
        kind.decode(state, columnValues, destRowIndex, count);
      }

      if (hasMods) {
        final ModsOperationUtil.ModsInfo modsInfo = modsInfoList.get(columnIndex);
        if (hasDeletionsInRange(modsInfo, fromTime, toTime)) {
          markDeletedCells(tablet, columnValues, columnIndex, from, destRowIndex, count, modsInfo);
        }
      }
      if (valueDeleteIntervals.get(i) != null) {
        markDeletedCells(
            tablet,
            columnValues,
            columnIndex,
            from,
            destRowIndex,
            count,
            valueDeleteIntervals.get(i));
      }
    }

    tablet.setRowSize(destRowIndex + count);
  }

  /**
   * Decodes the segment column by column, keeping only the rows that are not deleted by every
   * field. The values of the dropped rows are still decoded, because the decoders of the page are
   * sequential and the next segment continues where this one stops.
   */
  private void fillTabletWithDroppedRows(
      final Tablet tablet, final int destRowIndex, final int from, final int count) {
    final int words = (count + Long.SIZE - 1) / Long.SIZE;
    ensureKeptRowsCapacity(count, words);
    Arrays.fill(deletedCells, 0, fieldCount * words, 0L);

    final long[] timestamps = tablet.getTimestamps();
    int keptCount = 0;
    for (int row = 0; row < count; ++row) {
      final long time = times[from + row];
      final boolean timeDeleted = isTimeDeleted(time);
      boolean kept = false;
      for (int i = 0; i < fieldCount; ++i) {
        if (timeDeleted || isCellDeleted(i, time)) {
          deletedCells[i * words + (row >>> 6)] |= 1L << row;
        } else {
          kept = true;
        }
      }
      keptRows[row] = kept;
      if (kept) {
        timestamps[destRowIndex + keptCount] = time;
        ++keptCount;
      }
    }

    if (keptCount == 0) {
      for (int i = 0; i < fieldCount; ++i) {
        if (!pageStates[i].empty) {
          columnKinds[i].skip(pageStates[i], count);
        }
      }
      return;
    }

    final Object[] tabletValues = tablet.getValues();
    for (int i = 0; i < fieldCount; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Object columnValues = tabletValues[columnIndex];
      final ValuePageState state = pageStates[i];
      if (state.empty) {
        markRangeNull(tablet, columnValues, columnIndex, destRowIndex, keptCount);
        continue;
      }
      columnKinds[i].decodeKeepingRows(
          state,
          columnValues,
          destRowIndex,
          count,
          keptRows,
          deletedCells,
          i * words,
          nullMarks(tablet, columnIndex));
    }

    tablet.setRowSize(destRowIndex + keptCount);
  }

  /** Marks the cells of the segment that the modifications of the column deleted as null. */
  private void markDeletedCells(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int from,
      final int destRowIndex,
      final int count,
      final ModsOperationUtil.ModsInfo modsInfo) {
    final long fromTime = times[from];
    final long toTime = times[from + count - 1];
    if (!hasDeletionsInRange(modsInfo, fromTime, toTime)) {
      return;
    }
    final BitMap marks = nullMarks(tablet, columnIndex);
    final Binary[] binaries = columnValues instanceof Binary[] ? (Binary[]) columnValues : null;
    for (int row = 0; row < count; ++row) {
      if (ModsOperationUtil.isDelete(times[from + row], modsInfo)) {
        if (binaries != null) {
          binaries[destRowIndex + row] = Binary.EMPTY_VALUE;
        }
        marks.mark(destRowIndex + row);
      }
    }
  }

  /** Marks the cells of the segment that fall in the deleted intervals of the column as null. */
  private void markDeletedCells(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int from,
      final int destRowIndex,
      final int count,
      final List<TimeRange> deleteIntervals) {
    final BitMap marks = nullMarks(tablet, columnIndex);
    final Binary[] binaries = columnValues instanceof Binary[] ? (Binary[]) columnValues : null;
    for (int row = 0; row < count; ++row) {
      if (contains(deleteIntervals, times[from + row])) {
        if (binaries != null) {
          binaries[destRowIndex + row] = Binary.EMPTY_VALUE;
        }
        marks.mark(destRowIndex + row);
      }
    }
  }

  /** Whether the modification of the given field deletes the cell at the given time. */
  private boolean isCellDeleted(final int fieldIndex, final long time) {
    return ModsOperationUtil.isDelete(time, modsInfoList.get(deviceIdSize + fieldIndex));
  }

  private boolean isTimeDeleted(final long time) {
    return timeDeleteIntervals != null && contains(timeDeleteIntervals, time);
  }

  /**
   * Fills all the rows of the device id columns at once, because the device id is identical for all
   * the rows of a tablet.
   */
  static void fillDeviceIdColumns(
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
          tablet, dataTypeList, segmentIndex - 1, deviceIdSegments[segmentIndex], maxRowNumber);
    }
    // The device id columns that are not covered by the device id segments are always null
    for (; segmentIndex <= deviceIdSize; ++segmentIndex) {
      fillDeviceIdColumn(tablet, dataTypeList, segmentIndex - 1, null, maxRowNumber);
    }
  }

  private static void fillDeviceIdColumn(
      final Tablet tablet,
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
        for (int rowIndex = 0; rowIndex < maxRowNumber; ++rowIndex) {
          fillDeviceIdValue(tablet, columnIndex, dataType, null, rowIndex);
        }
        return;
      }
      Arrays.fill(values, 0, maxRowNumber, Binary.EMPTY_VALUE);
      nullMarks(tablet, columnIndex).markRange(0, maxRowNumber);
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

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Page decoding
  /////////////////////////////////////////////////////////////////////////////////////////////////

  private boolean isTimePageNeeded(final PageHeader pageHeader) {
    if (pageHeader.getUncompressedSize() == 0) {
      // Empty page, there is no row to read
      return false;
    }
    if (pageHeader.getEndTime() < startTime || pageHeader.getStartTime() > endTime) {
      return false;
    }
    return !isPageDeleted(pageHeader, timeDeleteIntervals);
  }

  /** Whether the page is entirely contained in the deleted intervals of the column. */
  private static boolean isPageDeleted(
      final PageHeader pageHeader, final List<TimeRange> deleteIntervals) {
    if (deleteIntervals == null || deleteIntervals.isEmpty()) {
      return false;
    }
    for (final TimeRange range : deleteIntervals) {
      if (range.contains(pageHeader.getStartTime(), pageHeader.getEndTime())) {
        return true;
      }
    }
    return false;
  }

  /** Skips the bodies of the page of the time column and of the value columns. */
  private void skipPageData(final PageHeader timePageHeader) {
    final ByteBuffer timeBuffer = timeChunk.getData();
    timeBuffer.position(timeBuffer.position() + timePageHeader.getCompressedSize());
    skipValuePageData();
  }

  private void skipValuePageData() {
    for (int i = 0; i < fieldCount; ++i) {
      final PageHeader valuePageHeader = valuePageHeaders[i];
      if (valuePageHeader != null) {
        final ByteBuffer valueBuffer = valueChunks.get(i).getData();
        valueBuffer.position(valueBuffer.position() + valuePageHeader.getCompressedSize());
      }
    }
  }

  /** Decodes all the times of the page into the reusable time array. */
  private void decodeTimes(final ByteBuffer timePageData, final PageHeader timePageHeader)
      throws IOException {
    final Decoder timeDecoder =
        Decoder.getDecoderByType(timeChunkHeader.getEncodingType(), TSDataType.INT64);

    if (timePageHeader.getStatistics() != null) {
      final int expected = (int) timePageHeader.getStatistics().getCount();
      if (times.length < expected) {
        times = new long[expected];
      }
    }

    int count = 0;
    while (timeDecoder.hasNext(timePageData)) {
      if (count == times.length) {
        times = Arrays.copyOf(times, Math.max(1024, times.length << 1));
      }
      times[count++] = timeDecoder.readLong(timePageData);
    }
    pageRowCount = count;
  }

  private void clearPage() {
    pageRowCount = 0;
    cursor = 0;
    endRow = 0;
    currentPageRamBytes = 0;
  }

  private int firstRowAtOrAfter(final long time) {
    int low = 0;
    int high = pageRowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] < time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  private int firstRowAfter(final long time) {
    int low = 0;
    int high = pageRowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] <= time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  /** Whether some row of {@code [fromTime, toTime]} is deleted by the mods of the given column. */
  private static boolean hasDeletionsInRange(
      final ModsOperationUtil.ModsInfo modsInfo, final long fromTime, final long toTime) {
    if (modsInfo == null) {
      return false;
    }
    final List<org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry> mods =
        modsInfo.getMods();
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

  private static boolean hasDeletionsInRange(
      final List<TimeRange> deleteIntervals, final long fromTime, final long toTime) {
    if (deleteIntervals == null || deleteIntervals.isEmpty()) {
      return false;
    }
    for (final TimeRange range : deleteIntervals) {
      if (range.overlaps(new TimeRange(fromTime, toTime))) {
        return true;
      }
    }
    return false;
  }

  private static boolean contains(final List<TimeRange> deleteIntervals, final long time) {
    for (final TimeRange range : deleteIntervals) {
      if (range.contains(time)) {
        return true;
      }
    }
    return false;
  }

  private void ensureKeptRowsCapacity(final int rowCount, final int words) {
    if (keptRows.length < rowCount) {
      keptRows = new boolean[rowCount];
    }
    if (deletedCells.length < fieldCount * words) {
      deletedCells = new long[fieldCount * words];
    }
  }

  @Override
  public void close() {
    timeChunk.close();
    for (final Chunk valueChunk : valueChunks) {
      if (valueChunk != null) {
        valueChunk.close();
      }
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Tablet helpers
  /////////////////////////////////////////////////////////////////////////////////////////////////

  private static BitMap nullMarks(final Tablet tablet, final int columnIndex) {
    BitMap[] bitMaps = tablet.getBitMaps();
    if (bitMaps == null) {
      bitMaps = new BitMap[tablet.getValues().length];
      tablet.setBitMaps(bitMaps);
    }
    if (bitMaps[columnIndex] == null) {
      bitMaps[columnIndex] = new BitMap(tablet.getMaxRowNumber());
    }
    return bitMaps[columnIndex];
  }

  private static void markRangeNull(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int rowIndex,
      final int count) {
    if (columnValues instanceof Binary[]) {
      // Keep the same placeholder as the row based parser for null text values
      Arrays.fill((Binary[]) columnValues, rowIndex, rowIndex + count, Binary.EMPTY_VALUE);
    }
    nullMarks(tablet, columnIndex).markRange(rowIndex, count);
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Page state
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** The decoded state of the value page of one column. */
  private static final class ValuePageState {

    /** The null bitmap of the page, 1 meaning that the value is present. */
    private byte[] nullBitmap = new byte[0];

    private ByteBuffer buffer;
    private Decoder decoder;

    /** The number of values the page holds, which may be shorter than the time page. */
    private int valueCount;

    private int valueBytes;
    private boolean empty;
    private boolean hasNulls;
    private int position;

    void setEmpty() {
      empty = true;
      hasNulls = false;
      buffer = null;
      decoder = null;
      valueCount = 0;
      valueBytes = 0;
      position = 0;
    }

    /**
     * Splits a decompressed value page into the null bitmap and the encoded values, which is the
     * layout the page writer uses.
     */
    void init(final ByteBuffer pageData, final Decoder decoder) {
      if (!pageData.hasRemaining()) {
        setEmpty();
        return;
      }

      final int size = ReadWriteIOUtils.readInt(pageData);
      if (size <= 0) {
        setEmpty();
        return;
      }

      final int bitmapBytes = (size + 7) >>> 3;
      if (nullBitmap.length < bitmapBytes) {
        nullBitmap = new byte[bitmapBytes];
      }
      pageData.get(nullBitmap, 0, bitmapBytes);

      empty = false;
      valueCount = size;
      buffer = pageData;
      this.decoder = decoder;
      position = 0;
      valueBytes = pageData.remaining();
      hasNulls = containsNull();
    }

    /** Whether the page holds a null value, which is rare enough to be detected only once. */
    private boolean containsNull() {
      final int wholeBytes = valueCount >>> 3;
      for (int i = 0; i < wholeBytes; ++i) {
        if (nullBitmap[i] != (byte) 0xFF) {
          return true;
        }
      }
      if ((valueCount & 7) != 0) {
        final int usedBits = valueCount & 7;
        return (nullBitmap[wholeBytes] & (0xFF << (8 - usedBits))) != (0xFF << (8 - usedBits));
      }
      return false;
    }
  }

  private static boolean isValuePresent(final byte[] nullBitmap, final int position) {
    return (nullBitmap[position >>> 3] & (PRESENT_BIT_MASK >>> (position & 7))) != 0;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Type specialized decoders
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * A type specialized decoder, which replaces the per-cell dispatch of a boxed value. The kind is
   * derived from the data type of the column, so that no check is needed while decoding.
   */
  private enum ColumnKind {
    LONG {
      @Override
      void decode(
          final ValuePageState state, final Object values, final int offset, final int count) {
        final long[] target = (long[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        for (int row = 0; row < count; ++row) {
          target[offset + row] = decoder.readLong(buffer);
        }
        state.position += count;
      }

      @Override
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readLong(buffer);
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final long[] target = (long[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final long value = present ? decoder.readLong(buffer) : 0L;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readLong(buffer);
          }
        }
        state.position = position;
      }
    },
    INT {
      @Override
      void decode(
          final ValuePageState state, final Object values, final int offset, final int count) {
        final int[] target = (int[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        for (int row = 0; row < count; ++row) {
          target[offset + row] = decoder.readInt(buffer);
        }
        state.position += count;
      }

      @Override
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readInt(buffer);
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final int[] target = (int[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final int value = present ? decoder.readInt(buffer) : 0;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readInt(buffer);
          }
        }
        state.position = position;
      }
    },
    FLOAT {
      @Override
      void decode(
          final ValuePageState state, final Object values, final int offset, final int count) {
        final float[] target = (float[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        for (int row = 0; row < count; ++row) {
          target[offset + row] = decoder.readFloat(buffer);
        }
        state.position += count;
      }

      @Override
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readFloat(buffer);
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final float[] target = (float[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final float value = present ? decoder.readFloat(buffer) : 0f;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readFloat(buffer);
          }
        }
        state.position = position;
      }
    },
    DOUBLE {
      @Override
      void decode(
          final ValuePageState state, final Object values, final int offset, final int count) {
        final double[] target = (double[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        for (int row = 0; row < count; ++row) {
          target[offset + row] = decoder.readDouble(buffer);
        }
        state.position += count;
      }

      @Override
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readDouble(buffer);
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final double[] target = (double[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final double value = present ? decoder.readDouble(buffer) : 0d;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readDouble(buffer);
          }
        }
        state.position = position;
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
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readBoolean(buffer);
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final boolean[] target = (boolean[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final boolean value = present && decoder.readBoolean(buffer);
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readBoolean(buffer);
          }
        }
        state.position = position;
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
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = decoder.readBinary(buffer);
          } else {
            target[offset + row] = Binary.EMPTY_VALUE;
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final Binary[] target = (Binary[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final Binary value = present ? decoder.readBinary(buffer) : Binary.EMPTY_VALUE;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = value;
          } else {
            target[index] = Binary.EMPTY_VALUE;
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readBinary(buffer);
          }
        }
        state.position = position;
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
      void decodeWithNulls(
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
          if (isValuePresent(nullBitmap, position)) {
            target[offset + row] = DateUtils.parseIntToLocalDate(decoder.readInt(buffer));
          } else {
            nullMarks.mark(offset + row);
          }
        }
        state.position = position;
      }

      @Override
      void decodeKeepingRows(
          final ValuePageState state,
          final Object values,
          final int offset,
          final int count,
          final boolean[] keptRows,
          final long[] deletedCells,
          final int deletedCellsOffset,
          final BitMap nullMarks) {
        final LocalDate[] target = (LocalDate[]) values;
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        int index = offset;
        for (int row = 0; row < count; ++row, ++position) {
          final boolean present = isValuePresent(nullBitmap, position);
          final int value = present ? decoder.readInt(buffer) : 0;
          if (!keptRows[row]) {
            continue;
          }
          if (present && (deletedCells[deletedCellsOffset + (row >>> 6)] & (1L << row)) == 0) {
            target[index] = DateUtils.parseIntToLocalDate(value);
          } else {
            nullMarks.mark(index);
          }
          ++index;
        }
        state.position = position;
      }

      @Override
      void skip(final ValuePageState state, final int count) {
        final Decoder decoder = state.decoder;
        final ByteBuffer buffer = state.buffer;
        final byte[] nullBitmap = state.nullBitmap;
        int position = state.position;
        for (int row = 0; row < count; ++row, ++position) {
          if (isValuePresent(nullBitmap, position)) {
            decoder.readInt(buffer);
          }
        }
        state.position = position;
      }
    };

    abstract void decode(ValuePageState state, Object values, int offset, int count);

    abstract void decodeWithNulls(
        ValuePageState state, Object values, int offset, int count, BitMap nullMarks);

    abstract void decodeKeepingRows(
        ValuePageState state,
        Object values,
        int offset,
        int count,
        boolean[] keptRows,
        long[] deletedCells,
        int deletedCellsOffset,
        BitMap nullMarks);

    abstract void skip(ValuePageState state, int count);

    static ColumnKind of(final TSDataType dataType) {
      if (dataType == null) {
        return BINARY;
      }
      switch (dataType) {
        case INT64:
        case TIMESTAMP:
          return LONG;
        case INT32:
          return INT;
        case FLOAT:
          return FLOAT;
        case DOUBLE:
          return DOUBLE;
        case BOOLEAN:
          return BOOLEAN;
        case DATE:
          return DATE;
        case TEXT:
        case STRING:
        case BLOB:
        case OBJECT:
        default:
          return BINARY;
      }
    }
  }
}
