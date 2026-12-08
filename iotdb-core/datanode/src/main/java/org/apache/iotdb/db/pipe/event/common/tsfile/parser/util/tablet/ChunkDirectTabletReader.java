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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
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
 */
public final class ChunkDirectTabletReader extends AbstractDirectTabletReader {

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

  private final Chunk timeChunk;
  private final List<Chunk> valueChunks;
  private final List<TSDataType> fieldDataTypes;
  private final ColumnKind[] columnKinds;
  private final int fieldCount;
  private final int deviceIdSize;

  private final ChunkHeader timeChunkHeader;
  private final ChunkHeader[] valueChunkHeaders;
  private final EncryptParameter encryptParam;
  private final DeleteIntervals timeDeleteIntervals;
  private final DeleteIntervals[] valueDeleteIntervals;

  private final AlignedValuePage[] pageStates;
  private final PageHeader[] valuePageHeaders;

  private final boolean hasMods;
  private final List<ModsOperationUtil.ModsInfo> modsInfoList;
  private final ModsOperationUtil.ModsInfo timeModsInfo;
  private final DeletionMarks timeDeletionMarks = new DeletionMarks();
  private final DeletionMarks[] valueDeletionMarks;
  private final RowRuns columnAbsent = new RowRuns();
  private final RowRuns absentIntersection = new RowRuns();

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
    super(startTime, endTime, trackPointCounts);
    this.timeChunk = timeChunk;
    this.valueChunks = valueChunks;
    this.fieldDataTypes = fieldDataTypes;
    this.fieldCount = fieldDataTypes.size();
    this.deviceIdSize = deviceIdSize;
    this.hasMods = hasMods;
    this.modsInfoList = modsInfoList;
    this.timeModsInfo = timeModsInfo;
    this.rowRetention = rowRetention;

    this.timeChunkHeader = timeChunk.getHeader();
    this.encryptParam = timeChunk.getEncryptParam();
    this.timeDeleteIntervals = new DeleteIntervals(timeChunk.getDeleteIntervalList());

    this.valueChunkHeaders = new ChunkHeader[fieldCount];
    this.valueDeleteIntervals = new DeleteIntervals[fieldCount];
    this.pageStates = new AlignedValuePage[fieldCount];
    this.valuePageHeaders = new PageHeader[fieldCount];
    this.columnKinds = new ColumnKind[fieldCount];
    this.valueDeletionMarks = new DeletionMarks[fieldCount];
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      valueChunkHeaders[i] = valueChunk == null ? null : valueChunk.getHeader();
      valueDeleteIntervals[i] =
          new DeleteIntervals(valueChunk == null ? null : valueChunk.getDeleteIntervalList());
      pageStates[i] = new AlignedValuePage();
      valueDeletionMarks[i] = new DeletionMarks();
      columnKinds[i] = ColumnKind.of(fieldDataTypes.get(i));
    }
  }

  @Override
  public long binaryValueBytes() {
    long bytes = 0;
    for (int i = 0; i < fieldCount; ++i) {
      if (columnKinds[i] == ColumnKind.BINARY) {
        bytes += pageStates[i].valueBytes;
      }
    }
    return bytes;
  }

  @Override
  public boolean hasNextPage() {
    return timeChunk.getData().hasRemaining();
  }

  /**
   * Estimates the memory the pages of a chunk occupy once decompressed, by walking their headers.
   * The pages are not decompressed and the data of the chunk is not consumed.
   */
  public static long estimatePageBytes(final Chunk chunk) {
    return PageIo.estimatePageBytes(chunk);
  }

  /**
   * Moves to the next page that contains at least one row in {@code [startTime, endTime]}. The
   * pages that are entirely out of the range, or entirely deleted, are skipped before they are
   * decompressed, so that they cost the memory of their compressed body only.
   *
   * @return whether such a page exists
   */
  @Override
  public boolean loadNextPage() throws IOException {
    final ByteBuffer timeBuffer = timeChunk.getData();
    while (timeBuffer.hasRemaining()) {
      final int currentPageIndex = pageIndex++;
      final PageHeader timePageHeader =
          PageIo.readPageHeader(timeBuffer, timeChunkHeader, timeChunk.getChunkStatistic());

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
            PageIo.readPageHeader(
                valueChunk.getData(), valueChunkHeaders[i], valueChunk.getChunkStatistic());
      }

      if (!isTimePageNeeded(timePageHeader)) {
        skipPageData(timePageHeader);
        clearPage();
        continue;
      }

      final ByteBuffer timePageData =
          PageIo.decompress(
              timePageHeader, timeBuffer, timeChunkHeader, encryptParam, currentPageIndex);
      decodeTimes(
          timePageData,
          Decoder.getDecoderByType(timeChunkHeader.getEncodingType(), TSDataType.INT64),
          PageIo.expectedRows(timePageHeader));

      if (!clipPageToRange()) {
        skipValuePageData();
        clearPage();
        continue;
      }
      final int from = cursor;

      long ramBytes = (long) pageRowCount * Long.BYTES;
      for (int i = 0; i < fieldCount; ++i) {
        final AlignedValuePage state = pageStates[i];
        final PageHeader valuePageHeader = valuePageHeaders[i];
        final Chunk valueChunk = valueChunks.get(i);
        if (valuePageHeader == null
            || valueChunk == null
            || valuePageHeader.getUncompressedSize() == 0) {
          // The column has no chunk in this group, or an empty page: every cell is null. The body
          // is normally absent, but a page that carries one has to be consumed, otherwise the next
          // header is read from the middle of its body
          if (valueChunk != null
              && valuePageHeader != null
              && valuePageHeader.getCompressedSize() > 0) {
            PageIo.skipBody(valuePageHeader, valueChunk.getData());
          }
          state.setEmpty();
          continue;
        }
        if (isPageDeleted(valuePageHeader, valueDeleteIntervals[i])) {
          PageIo.skipBody(valuePageHeader, valueChunk.getData());
          state.setEmpty();
          continue;
        }

        final ByteBuffer valuePageData =
            PageIo.decompress(
                valuePageHeader,
                valueChunk.getData(),
                valueChunkHeaders[i],
                encryptParam,
                currentPageIndex);
        ramBytes += valuePageData.remaining();
        state.init(valuePageData, valueChunkHeaders[i].calculateDecoderForNonTimeChunk());
        if (from > 0) {
          columnKinds[i].skip(state, Math.min(from, state.valuesLeft()));
        }
      }

      currentPageRamBytes = ramBytes;
      finishPageLoad();
      return true;
    }

    clearPage();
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

  // -------------------------------------------------------------------------
  // Row retention and point counts
  // -------------------------------------------------------------------------

  @Override
  protected void prepareDeletionMarks() {
    timeDeletionMarks.begin(pageRowCount);
    timeDeletionMarks.markMods(times, timeModsInfo);
    timeDeleteIntervals.markRows(timeDeletionMarks, times);
    timeDeletionMarks.normalize();
    for (int i = 0; i < fieldCount; ++i) {
      final DeletionMarks marks = valueDeletionMarks[i];
      marks.begin(pageRowCount);
      if (hasMods) {
        marks.markMods(times, modsInfoList.get(deviceIdSize + i));
      }
      valueDeleteIntervals[i].markRows(marks, times);
      marks.normalize();
    }
  }

  @Override
  protected void buildDroppedRows(final RowRuns droppedRows) {
    if (rowRetention == RowRetention.KEEP_ALL_NULL_ROWS) {
      // A table keeps a row whose cells are all null. Only a deletion of the time column removes
      // the row, and that deletion is already a set of row runs.
      droppedRows.addClipped(timeDeletionMarks, cursor, endRow);
      droppedRows.normalize();
      return;
    }
    // A tree row is dropped when the time column deletes it, or when every value column is absent
    // there. Absence of a column is the union of its null runs, its value-count cutoff and its
    // deletion runs. One column that is present on every clipped row makes the intersection empty.
    boolean intersectionReady = false;
    for (int field = 0; field < fieldCount; ++field) {
      if (!appendAbsentRuns(field)) {
        droppedRows.addClipped(timeDeletionMarks, cursor, endRow);
        droppedRows.normalize();
        return;
      }
      if (!intersectionReady) {
        absentIntersection.copyFrom(columnAbsent);
        intersectionReady = true;
      } else {
        absentIntersection.intersect(columnAbsent);
        if (absentIntersection.isEmpty()) {
          droppedRows.addClipped(timeDeletionMarks, cursor, endRow);
          droppedRows.normalize();
          return;
        }
      }
    }
    if (!intersectionReady) {
      droppedRows.add(cursor, endRow);
    } else {
      droppedRows.copyFrom(absentIntersection);
    }
    droppedRows.addClipped(timeDeletionMarks, cursor, endRow);
    droppedRows.normalize();
  }

  /**
   * Writes the rows of {@code [cursor, endRow)} on which this column has no surviving cell.
   *
   * @return {@code false} when the column has a surviving cell on every clipped row
   */
  private boolean appendAbsentRuns(final int field) {
    columnAbsent.clear();
    final AlignedValuePage state = pageStates[field];
    if (state.empty || state.valueCount <= cursor) {
      columnAbsent.add(cursor, endRow);
      return true;
    }
    final int valueEnd = Math.min(endRow, state.valueCount);
    if (state.hasNulls) {
      state.collectAbsentRuns(cursor, valueEnd, columnAbsent);
    }
    if (valueEnd < endRow) {
      columnAbsent.add(valueEnd, endRow);
    }
    columnAbsent.addClipped(valueDeletionMarks[field], cursor, endRow);
    columnAbsent.normalize();
    return !columnAbsent.isEmpty();
  }

  @Override
  protected void countField(
      final int field, final long[] parsedCounts, final long[] expectedCounts) {
    final AlignedValuePage state = pageStates[field];
    if (state.empty || state.valueCount <= cursor) {
      return;
    }
    final int from = cursor;
    final int to = Math.min(endRow, state.valueCount);
    final int present = state.hasNulls ? state.countPresent(from, to) : to - from;
    if (present == 0) {
      return;
    }
    parsedCounts[field] = present;
    final DeletionMarks deletions = valueDeletionMarks[field];
    if (!deletions.hasAny()) {
      expectedCounts[field] = present;
      return;
    }
    final int deletedPresent =
        state.hasNulls
            ? presentInside(state, deletions, from, to)
            : deletions.overlapLength(from, to);
    expectedCounts[field] = present - deletedPresent;
  }

  /** Present values of {@code [from, to)} that also fall in a deletion run. */
  private static int presentInside(
      final AlignedValuePage state, final DeletionMarks deletions, final int from, final int to) {
    int count = 0;
    for (int i = 0, ranges = deletions.rangeCount(); i < ranges; ++i) {
      if (deletions.rangeStart(i) >= to) {
        break;
      }
      if (deletions.rangeEnd(i) <= from) {
        continue;
      }
      final int runStart = Math.max(deletions.rangeStart(i), from);
      final int runEnd = Math.min(deletions.rangeEnd(i), to);
      count += state.countPresent(runStart, runEnd);
    }
    return count;
  }

  @Override
  protected int fieldCount() {
    return fieldCount;
  }

  @Override
  protected void clearPageValues() {
    // The page bodies of the columns are not part of the reported page memory anymore, so the
    // buffers must not stay reachable while the reader skips pages
    for (final AlignedValuePage state : pageStates) {
      state.setEmpty();
    }
  }

  @Override
  protected void resetScanCursors() {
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

  // -------------------------------------------------------------------------
  // Tablet filling
  // -------------------------------------------------------------------------

  /**
   * Copies a contiguous segment of the current page into the tablet, one sequential decode per
   * column, so that the values are written only once and no intermediate array is created.
   */
  @Override
  protected void fillSegment(final Tablet tablet, final int from, final int count) {
    final int destRowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), destRowIndex, count);

    final Object[] tabletValues = tablet.getValues();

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

      markDeletedRuns(
          tablet, columnValues, columnIndex, from, destRowIndex, count, valueDeletionMarks[i]);
    }

    tablet.setRowSize(destRowIndex + count);
  }

  @Override
  protected void skipSegment(final int count) {
    for (int i = 0; i < fieldCount; ++i) {
      final AlignedValuePage state = pageStates[i];
      if (!state.empty) {
        columnKinds[i].skip(state, Math.min(count, state.valuesLeft()));
      }
    }
  }

  /**
   * Marks each deleted run of the segment on the tablet bitmap. A run is one {@code markRange}, not
   * one mark per row.
   */
  private static void markDeletedRuns(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int from,
      final int destRowIndex,
      final int count,
      final DeletionMarks deletionMarks) {
    if (!deletionMarks.hasAny()) {
      return;
    }
    final int end = from + count;
    BitMap marks = null;
    final Binary[] binaries = columnValues instanceof Binary[] ? (Binary[]) columnValues : null;
    for (int i = 0, ranges = deletionMarks.rangeCount(); i < ranges; ++i) {
      final int start = Math.max(deletionMarks.rangeStart(i), from);
      final int stop = Math.min(deletionMarks.rangeEnd(i), end);
      if (start >= stop) {
        continue;
      }
      if (marks == null) {
        marks = nullMarks(tablet, columnIndex);
      }
      final int dest = destRowIndex + (start - from);
      final int length = stop - start;
      marks.markRange(dest, length);
      if (binaries != null) {
        Arrays.fill(binaries, dest, dest + length, Binary.EMPTY_VALUE);
      }
    }
  }

  // -------------------------------------------------------------------------
  // Page decoding
  // -------------------------------------------------------------------------

  private boolean isTimePageNeeded(final PageHeader pageHeader) {
    return PageIo.isPageInRange(pageHeader, startTime, endTime)
        && !isPageDeleted(pageHeader, timeDeleteIntervals);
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
    PageIo.skipBody(timePageHeader, timeChunk.getData());
    skipValuePageData();
  }

  private void skipValuePageData() {
    for (int i = 0; i < fieldCount; ++i) {
      final PageHeader valuePageHeader = valuePageHeaders[i];
      if (valuePageHeader != null) {
        PageIo.skipBody(valuePageHeader, valueChunks.get(i).getData());
      }
    }
  }

  // -------------------------------------------------------------------------
  // Device id columns
  // -------------------------------------------------------------------------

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

  // -------------------------------------------------------------------------
  // Tablet helpers
  // -------------------------------------------------------------------------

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
