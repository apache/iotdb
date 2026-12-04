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

import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

/**
 * Reads the pages of an aligned chunk group of a TsFile and decodes them straight into the typed
 * arrays of a {@link Tablet}.
 *
 * <p>It serves both models: the table model reads a chunk group whose tag columns are filled once
 * per tablet, while the tree model reads one of the aligned chunk groups of a device, where the
 * measurement columns are the only value columns and a row exists only if one of them survives.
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
public final class ChunkDirectTabletReader implements TabletPageReader {

  /** How the reader decides whether a row of the page belongs to the tablet. */
  public enum RowRetention {
    /**
     * Keep a row whose cells are all null, as a table query does: the row of a table is defined by
     * its timestamp and its tags.
     */
    KEEP_ALL_NULL_ROWS,
    /**
     * Drop a row without a single surviving cell, as the tree model does: a row exists only if at
     * least one measurement has a value that is neither null nor deleted.
     */
    DROP_ROWS_WITHOUT_KEPT_CELL
  }

  private final RowRetention rowRetention;
  private final boolean trackPointCounts;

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
  private final DeleteIntervals timeDeleteIntervals;
  private final DeleteIntervals[] valueDeleteIntervals;

  private final AlignedValuePage[] pageStates;
  private final PageHeader[] valuePageHeaders;

  /** The decoded times of the current page. It starts empty and is grown by the first page. */
  private long[] times = new long[0];

  private int pageRowCount;
  private int cursor;
  private int endRow;
  private long currentPageRamBytes;
  private int pageIndex;

  /**
   * The rows of the current page that are dropped by {@link
   * RowRetention#DROP_ROWS_WITHOUT_KEPT_CELL}, or null when every row of the page is kept.
   */
  private boolean[] rowDropped;

  /**
   * The present values of the current page per column, only tracked when the caller asks for it.
   */
  private long[] parsedCounts;

  private long[] expectedCounts;

  private final boolean hasMods;
  private final List<ModsOperationUtil.ModsInfo> modsInfoList;
  private final ModsOperationUtil.ModsInfo timeModsInfo;

  public ChunkDirectTabletReader(
      final Chunk timeChunk,
      final List<Chunk> valueChunks,
      final List<TSDataType> fieldDataTypes,
      final int deviceIdSize,
      final long startTime,
      final long endTime,
      final boolean hasMods,
      final List<ModsOperationUtil.ModsInfo> modsInfoList,
      final ModsOperationUtil.ModsInfo timeModsInfo,
      final RowRetention rowRetention,
      final boolean trackPointCounts) {
    this.timeChunk = timeChunk;
    this.valueChunks = valueChunks;
    this.fieldDataTypes = fieldDataTypes;
    this.fieldCount = fieldDataTypes.size();
    this.deviceIdSize = deviceIdSize;
    this.startTime = startTime;
    this.endTime = endTime;
    this.hasMods = hasMods;
    this.modsInfoList = modsInfoList;
    this.timeModsInfo = timeModsInfo;
    this.rowRetention = rowRetention;
    this.trackPointCounts = trackPointCounts;

    this.timeChunkHeader = timeChunk.getHeader();
    this.singlePageChunk =
        (timeChunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
    this.encryptParam = timeChunk.getEncryptParam();
    this.timeDeleteIntervals = new DeleteIntervals(timeChunk.getDeleteIntervalList());

    this.valueChunkHeaders = new ChunkHeader[fieldCount];
    this.valueDeleteIntervals = new DeleteIntervals[fieldCount];
    this.pageStates = new AlignedValuePage[fieldCount];
    this.valuePageHeaders = new PageHeader[fieldCount];
    this.columnKinds = new ColumnKind[fieldCount];
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      valueChunkHeaders[i] = valueChunk == null ? null : valueChunk.getHeader();
      valueDeleteIntervals[i] =
          new DeleteIntervals(valueChunk == null ? null : valueChunk.getDeleteIntervalList());
      pageStates[i] = new AlignedValuePage();
      columnKinds[i] = ColumnKind.of(fieldDataTypes.get(i));
    }
  }

  /** Whether the current page still has a row that is not parsed. */
  public boolean hasCurrentRow() {
    return cursor < endRow;
  }

  /** The number of rows of the current page that are not parsed. */
  public int remainingRows() {
    return endRow - cursor;
  }

  /** The memory the decoded pages of the current page group occupy. */
  public long currentPageRamBytes() {
    return currentPageRamBytes;
  }

  @Override
  public boolean hasNextPage() {
    return timeChunk.getData().hasRemaining();
  }

  @Override
  public long peekNextPageBytes() {
    final ByteBuffer timeBuffer = timeChunk.getData().duplicate();
    if (!timeBuffer.hasRemaining()) {
      return 0L;
    }
    long bytes = 0L;
    final PageHeader timePageHeader =
        singlePageChunk
            ? PageHeader.deserializeFrom(timeBuffer, timeChunk.getChunkStatistic())
            : PageHeader.deserializeFrom(timeBuffer, timeChunkHeader.getDataType());
    bytes += timePageHeader.getUncompressedSize();
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      if (valueChunk == null) {
        continue;
      }
      final ByteBuffer valueBuffer = valueChunk.getData().duplicate();
      if (!valueBuffer.hasRemaining()) {
        continue;
      }
      final PageHeader valuePageHeader =
          (valueChunkHeaders[i].getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER
              ? PageHeader.deserializeFrom(valueBuffer, valueChunk.getChunkStatistic())
              : PageHeader.deserializeFrom(valueBuffer, valueChunkHeaders[i].getDataType());
      bytes += valuePageHeader.getUncompressedSize();
    }
    return bytes;
  }

  /**
   * The uncompressed size of the variable length values of the current page, which is used to
   * estimate the memory cost of the tablet that will be built from it.
   */
  public long binaryValueBytes() {
    long bytes = 0;
    for (int i = 0; i < fieldCount; ++i) {
      if (columnKinds[i] == ColumnKind.BINARY) {
        bytes += pageStates[i].valueBytes;
      }
    }
    return bytes;
  }

  /** The number of rows the current page holds, whatever the time range of the parser is. */
  public int pageRowCount() {
    return pageRowCount;
  }

  /**
   * Estimates the memory the pages of a chunk occupy once decompressed, by peeking the header of
   * its first page. The page is not decompressed and the data of the chunk is not consumed, so the
   * estimate costs one header parse per column.
   */
  public static long estimatePageBytes(final Chunk chunk) {
    final ByteBuffer buffer = chunk.getData().duplicate();
    buffer.rewind();
    if (!buffer.hasRemaining()) {
      return 0;
    }
    try {
      final ChunkHeader header = chunk.getHeader();
      final boolean singlePageChunk =
          (header.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
      // The pages of the column are decoded one at a time, so its peak is the largest page and not
      // the first one: the pages that follow are skipped by their headers without decompression
      long maxPageBytes = 0;
      while (buffer.hasRemaining()) {
        final PageHeader pageHeader =
            singlePageChunk
                ? PageHeader.deserializeFrom(buffer, chunk.getChunkStatistic())
                : PageHeader.deserializeFrom(buffer, header.getDataType());
        maxPageBytes = Math.max(maxPageBytes, pageHeader.getUncompressedSize());
        final int compressedSize = pageHeader.getCompressedSize();
        if (singlePageChunk || compressedSize < 0 || compressedSize > buffer.remaining()) {
          break;
        }
        // An all-null page is stored as a header without a body (compressedSize == 0), so the next
        // header follows immediately and the walk must not stop at it: the largest page may be
        // stored after an empty one
        buffer.position(buffer.position() + compressedSize);
      }
      return maxPageBytes > 0 ? maxPageBytes : chunk.getData().remaining();
    } catch (final RuntimeException e) {
      // A chunk whose pages cannot be parsed is not expected here; the compressed size is the best
      // remaining upper bound of what the chunk costs before it is decompressed
      return chunk.getData().remaining();
    }
  }

  /**
   * Moves to the next page that contains at least one row in {@code [startTime, endTime]}. The
   * pages that are entirely out of the range, or entirely deleted, are skipped before they are
   * decompressed, so that they cost the memory of their compressed body only.
   *
   * @return whether such a page exists
   */
  public boolean loadNextPage() throws IOException {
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
        // Every chunk carries its own page marker: a value chunk may hold several pages although
        // the time chunk of the same group holds one, and the other way round
        valuePageHeaders[i] =
            (valueChunkHeaders[i].getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER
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
        final AlignedValuePage state = pageStates[i];
        final PageHeader valuePageHeader = valuePageHeaders[i];
        final Chunk valueChunk = valueChunks.get(i);
        if (valuePageHeader == null
            || valueChunk == null
            || valuePageHeader.getUncompressedSize() == 0) {
          // The column has no chunk in this group, or an empty page: every cell is null. The body
          // is
          // normally absent, but a page that carries one has to be consumed, otherwise the next
          // header is read from the middle of its body
          if (valueChunk != null
              && valuePageHeader != null
              && valuePageHeader.getCompressedSize() > 0) {
            valueChunk
                .getData()
                .position(valueChunk.getData().position() + valuePageHeader.getCompressedSize());
          }
          state.setEmpty();
          continue;
        }
        if (isPageDeleted(valuePageHeader, valueDeleteIntervals[i])) {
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
          columnKinds[i].skip(state, Math.min(from, state.valuesLeft()));
        }
      }

      cursor = from;
      endRow = to;
      currentPageRamBytes = ramBytes;
      // The retention pass and the point count both walk the delete intervals and the
      // modifications of the page from its first row, so the cursors they leave must not be seen by
      // the decoding pass that follows.
      resetScanCursors();
      rowDropped =
          rowRetention == RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL ? computeRowDropped() : null;
      if (trackPointCounts) {
        countPagePoints();
      } else {
        parsedCounts = null;
        expectedCounts = null;
      }
      resetScanCursors();
      return true;
    }

    clearPage();
    return false;
  }

  /**
   * Decodes the rows of the current page into the given tablet, starting at its current row.
   *
   * <p>The rows that do not belong to the tablet as a whole, which are the rows in the deleted
   * intervals of the time column, in a modification that affects every measurement, or - for the
   * tree model - without a single surviving cell, are skipped, because a query on the TsFile does
   * not return them either. The rows that only lose some of their cells are kept, with the deleted
   * cells marked null.
   *
   * @param maxRows the number of rows the tablet can still hold
   */
  public void fillTablet(final Tablet tablet, final int maxRows) {
    if (!hasRowDeletions()) {
      final int count = Math.min(endRow - cursor, maxRows);
      if (count <= 0) {
        return;
      }
      fillTabletInBulk(tablet, tablet.getRowSize(), cursor, count);
      cursor += count;
      return;
    }

    // The dropped rows break the page into segments of consecutive rows that are kept, and each
    // segment is still filled with one sequential decode per column. The decoders of the columns
    // are advanced over the dropped rows, which are not written to the tablet at all.
    int remainingRows = maxRows;
    while (cursor < endRow && remainingRows > 0) {
      final int segmentStart = nextKeptRow(cursor);
      if (segmentStart > cursor) {
        skipRows(segmentStart - cursor);
        cursor = segmentStart;
      }
      if (cursor >= endRow) {
        break;
      }
      final int segmentEnd = nextDeletedRow(cursor, Math.min(endRow, cursor + remainingRows));
      fillTabletInBulk(tablet, tablet.getRowSize(), cursor, segmentEnd - cursor);
      remainingRows -= segmentEnd - cursor;
      cursor = segmentEnd;
    }
  }

  /** Whether some row of the current page must not be written to the tablet. */
  private boolean hasRowDeletions() {
    return rowDropped != null || hasTimeRowDeletions();
  }

  private boolean hasTimeRowDeletions() {
    return !timeDeleteIntervals.isEmpty()
        || (timeModsInfo != null && !timeModsInfo.getMods().isEmpty());
  }

  /** Whether the row does not exist for a query, by the time column or by the model's retention. */
  private boolean isRowDropped(final int row) {
    if (rowDropped != null) {
      return rowDropped[row];
    }
    return isTimeRowDeleted(times[row]);
  }

  /** Whether the time column deletes the whole row, whatever the model of the file is. */
  private boolean isTimeRowDeleted(final long time) {
    return (!timeDeleteIntervals.isEmpty() && timeDeleteIntervals.contains(time))
        || ModsOperationUtil.isDelete(time, timeModsInfo);
  }

  private void resetScanCursors() {
    timeDeleteIntervals.reset();
    for (final DeleteIntervals intervals : valueDeleteIntervals) {
      if (intervals != null) {
        intervals.reset();
      }
    }
    if (modsInfoList != null) {
      for (final ModsOperationUtil.ModsInfo modsInfo : modsInfoList) {
        if (modsInfo != null) {
          modsInfo.setCurrentIndex(0);
        }
      }
    }
    if (timeModsInfo != null) {
      timeModsInfo.setCurrentIndex(0);
    }
  }

  /**
   * Whether the row has at least one cell that survives: the cell is present, and neither deleted
   * by the modifications of its measurement nor in the deleted intervals of its value chunk.
   */
  private boolean rowSurvives(final int row) {
    final long time = times[row];
    if (isTimeRowDeleted(time)) {
      return false;
    }
    for (int i = 0; i < fieldCount; ++i) {
      if (cellSurvives(i, row, time)) {
        return true;
      }
    }
    return false;
  }

  private boolean cellSurvives(final int fieldIndex, final int row, final long time) {
    final AlignedValuePage state = pageStates[fieldIndex];
    if (state.empty) {
      return false;
    }
    if (state.hasNulls && !AlignedValuePage.isValuePresent(state.nullBitmap, row)) {
      return false;
    }
    if (hasMods && ModsOperationUtil.isDelete(time, modsInfoList.get(deviceIdSize + fieldIndex))) {
      return false;
    }
    return valueDeleteIntervals[fieldIndex].isEmpty()
        || !valueDeleteIntervals[fieldIndex].contains(time);
  }

  /**
   * The rows of the page that have no surviving cell, or null when every row of the page is kept.
   * The rows are visited in ascending time order so that the forward cursors of the delete
   * intervals stay valid.
   */
  private boolean[] computeRowDropped() {
    if (!hasMods && !hasTimeRowDeletions() && !anyValuePageHasNulls()) {
      return null;
    }
    boolean[] dropped = null;
    for (int row = 0; row < pageRowCount; ++row) {
      if (!rowSurvives(row)) {
        if (dropped == null) {
          dropped = new boolean[pageRowCount];
        }
        dropped[row] = true;
      }
    }
    return dropped;
  }

  private boolean anyValuePageHasNulls() {
    for (final AlignedValuePage state : pageStates) {
      if (!state.empty && state.hasNulls) {
        return true;
      }
    }
    return false;
  }

  /**
   * Counts, per column, the values that the point metrics of the parser report for the current
   * page: the present values, and those that neither a modification nor a deleted interval hides.
   */
  private void countPagePoints() {
    parsedCounts = new long[fieldCount];
    expectedCounts = new long[fieldCount];
    for (int i = 0; i < fieldCount; ++i) {
      final AlignedValuePage state = pageStates[i];
      if (state.empty) {
        continue;
      }
      for (int row = cursor; row < endRow; ++row) {
        if (state.hasNulls && !AlignedValuePage.isValuePresent(state.nullBitmap, row)) {
          continue;
        }
        ++parsedCounts[i];
        final long time = times[row];
        if ((!hasMods || !ModsOperationUtil.isDelete(time, modsInfoList.get(deviceIdSize + i)))
            && (valueDeleteIntervals[i].isEmpty() || !valueDeleteIntervals[i].contains(time))) {
          ++expectedCounts[i];
        }
      }
    }
  }

  /** The present values of the current page per column, or null when they are not tracked. */
  public long[] parsedCounts() {
    return parsedCounts;
  }

  /** The values of the current page that survive per column, or null when they are not tracked. */
  public long[] expectedCounts() {
    return expectedCounts;
  }

  /**
   * The first row in the current page that is not dropped, starting from the given row, or the end
   * of the page if every one of them is dropped.
   */
  private int nextKeptRow(final int from) {
    int row = from;
    while (row < endRow && isRowDropped(row)) {
      ++row;
    }
    return row;
  }

  /** The first dropped row in [from, limit), or limit if every row of the range is kept. */
  private int nextDeletedRow(final int from, final int limit) {
    int row = from + 1;
    while (row < limit && !isRowDropped(row)) {
      ++row;
    }
    return row;
  }

  /** Skips the values of the given number of rows, which are deleted, in every column decoder. */
  private void skipRows(final int count) {
    for (int i = 0; i < fieldCount; ++i) {
      final AlignedValuePage state = pageStates[i];
      if (!state.empty) {
        columnKinds[i].skip(state, Math.min(count, state.valuesLeft()));
      }
    }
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
      final AlignedValuePage state = pageStates[i];
      if (state.empty) {
        markRangeNull(tablet, columnValues, columnIndex, destRowIndex, count);
        continue;
      }

      // A value page may hold fewer values than the time page, in which case the rows without a
      // value are null. The decoder must not be advanced past the values of the page.
      final int decodable = Math.min(count, state.valuesLeft());
      if (decodable < count) {
        markRangeNull(
            tablet, columnValues, columnIndex, destRowIndex + decodable, count - decodable);
      }
      if (decodable > 0) {
        final ColumnKind kind = columnKinds[i];
        if (state.hasNulls) {
          kind.decodeWithNulls(
              state, columnValues, destRowIndex, decodable, nullMarks(tablet, columnIndex));
        } else {
          kind.decode(state, columnValues, destRowIndex, decodable);
        }
      }

      if (hasMods) {
        final ModsOperationUtil.ModsInfo modsInfo = modsInfoList.get(columnIndex);
        if (hasDeletionsInRange(modsInfo, fromTime, toTime)) {
          markDeletedCells(tablet, columnValues, columnIndex, from, destRowIndex, count, modsInfo);
        }
      }
      if (!valueDeleteIntervals[i].isEmpty()) {
        markDeletedCells(
            tablet, columnValues, columnIndex, from, destRowIndex, count, valueDeleteIntervals[i]);
      }
    }

    tablet.setRowSize(destRowIndex + count);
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
      final DeleteIntervals deleteIntervals) {
    final BitMap marks = nullMarks(tablet, columnIndex);
    final Binary[] binaries = columnValues instanceof Binary[] ? (Binary[]) columnValues : null;
    for (int row = 0; row < count; ++row) {
      if (deleteIntervals.contains(times[from + row])) {
        if (binaries != null) {
          binaries[destRowIndex + row] = Binary.EMPTY_VALUE;
        }
        marks.mark(destRowIndex + row);
      }
    }
  }

  /**
   * Fills all the rows of the device id columns at once, because the device id is identical for all
   * the rows of a tablet.
   */
  public static void fillDeviceIdColumns(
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
      // The device id column is null: the text placeholder keeps the array free of nulls and the
      // bitmap keeps the cell null. The parser rejects tag columns that are not STRING before this
      // point, so the placeholder always matches the type of the column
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
    final Statistics<?> statistics = pageHeader.getStatistics();
    if (statistics == null) {
      // A page without statistics has no time range to prune with, so it has to be read
      return true;
    }
    if (statistics.getCount() == 0) {
      return false;
    }
    if (statistics.getEndTime() < startTime || statistics.getStartTime() > endTime) {
      return false;
    }
    return !isPageDeleted(pageHeader, timeDeleteIntervals);
  }

  /** Whether the page is entirely contained in the deleted intervals of the column. */
  private static boolean isPageDeleted(
      final PageHeader pageHeader, final DeleteIntervals deleteIntervals) {
    if (deleteIntervals.isEmpty()) {
      return false;
    }
    final Statistics<?> statistics = pageHeader.getStatistics();
    // An all-null page has no time range (its count is 0, so the default range is the whole long
    // domain), and a page without statistics has none either. Deciding on that range would advance
    // the cursor of the intervals to the end and would disable the deletions of the following
    // pages.
    if (statistics == null || statistics.getCount() == 0) {
      return false;
    }
    return deleteIntervals.coversPage(statistics.getStartTime(), statistics.getEndTime());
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
    rowDropped = null;
    parsedCounts = null;
    expectedCounts = null;
    // The page bodies of the columns are not part of the reported page memory anymore, so the
    // buffers must not stay reachable while the reader skips pages
    for (final AlignedValuePage state : pageStates) {
      state.setEmpty();
    }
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
}
