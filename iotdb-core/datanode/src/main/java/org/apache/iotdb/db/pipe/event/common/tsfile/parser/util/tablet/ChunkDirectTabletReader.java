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

import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.function.LongConsumer;

/**
 * Decodes an aligned chunk group straight into a {@link Tablet}. The table model fills the tag
 * columns once per tablet; the tree model drops a row when every value column is absent.
 */
public final class ChunkDirectTabletReader extends AbstractDirectTabletReader {

  /** How the reader decides whether a row of the page belongs to the tablet. */
  public enum RowRetention {
    /** Table model: keep a row whose cells are all null, because its timestamp defines it. */
    KEEP_ALL_NULL_ROWS,
    /** Tree model: drop a row without a single surviving cell. */
    DROP_ROWS_WITHOUT_KEPT_CELL
  }

  private final RowRetention rowRetention;

  private final Chunk timeChunk;
  private final List<Chunk> valueChunks;
  private final ColumnKind[] columnKinds;
  private final int fieldCount;
  private final int deviceIdSize;

  private final ChunkHeader timeChunkHeader;
  private final ChunkHeader[] valueChunkHeaders;
  private final EncryptParameter encryptParam;
  private IDecryptor decryptor;
  private PageHeader pendingHeader;

  private final TimeRangeSet timeDeletions;
  private final TimeRangeSet[] valueDeletions;
  private final RowRuns timeDeletionRuns = new RowRuns();
  private final RowRuns[] valueDeletionRuns;

  private final ValuePageState[] pageStates;
  private final PageHeader[] valuePageHeaders;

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
      final List<ModsOperationUtil.ModsInfo> fieldModsInfos,
      final ModsOperationUtil.ModsInfo timeModsInfo,
      final RowRetention rowRetention,
      final boolean trackPointCounts) {
    super(startTime, endTime, trackPointCounts);
    this.timeChunk = timeChunk;
    this.valueChunks = valueChunks;
    this.fieldCount = fieldDataTypes.size();
    this.deviceIdSize = deviceIdSize;
    this.rowRetention = rowRetention;

    this.timeChunkHeader = timeChunk.getHeader();
    this.encryptParam = timeChunk.getEncryptParam();
    this.timeDeletions =
        TimeRangeSet.of(timeChunk.getDeleteIntervalList(), hasMods ? timeModsInfo : null);

    this.valueChunkHeaders = new ChunkHeader[fieldCount];
    this.valueDeletions = new TimeRangeSet[fieldCount];
    this.valueDeletionRuns = new RowRuns[fieldCount];
    this.pageStates = new ValuePageState[fieldCount];
    this.valuePageHeaders = new PageHeader[fieldCount];
    this.columnKinds = new ColumnKind[fieldCount];

    final boolean hasFieldMods = hasMods && fieldModsInfos != null && !fieldModsInfos.isEmpty();
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      valueChunkHeaders[i] = valueChunk == null ? null : valueChunk.getHeader();
      valueDeletions[i] =
          TimeRangeSet.of(
              valueChunk == null ? null : valueChunk.getDeleteIntervalList(),
              hasFieldMods && i < fieldModsInfos.size() ? fieldModsInfos.get(i) : null);
      valueDeletionRuns[i] = new RowRuns();
      pageStates[i] = new ValuePageState();
      columnKinds[i] = ColumnKind.of(fieldDataTypes.get(i));
    }
  }

  public static long estimatePageBytes(final Chunk chunk) {
    return PageIo.estimatePageBytes(chunk, false);
  }

  public static long estimateTimePageBytes(final Chunk timeChunk) {
    return PageIo.estimatePageBytes(timeChunk, true);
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
    return pendingHeader != null || timeChunk.getData().hasRemaining();
  }

  /** Moves to the next page with a surviving row; fully deleted pages are skipped. */
  @Override
  public boolean loadNextPage(final LongConsumer reserve) throws IOException {
    final ByteBuffer timeBuffer = timeChunk.getData();
    try {
      while (hasNextPage()) {
        if (pendingHeader == null) {
          pendingHeader =
              PageIo.readPageHeader(timeBuffer, timeChunkHeader, timeChunk.getChunkStatistic());
          readValuePageHeaders();
        }
        final PageHeader timePageHeader = pendingHeader;

        if (!isTimePageNeeded(timePageHeader)) {
          if (trackPointCounts
              && PageIo.isPageFullyInsideRange(timePageHeader, startTime, endTime)
              && PageIo.isPageDeleted(timePageHeader, timeDeletions)) {
            recordSkippedTimeDeletedPageCounts();
          }
          skipPageData(timePageHeader);
          pendingHeader = null;
          ++pageIndex;
          clearPage();
          continue;
        }

        // Keep the parsed headers, body positions and encryption index until admission succeeds.
        long required =
            (long) timePageHeader.getUncompressedSize()
                + (long) Math.max(times.length, PageIo.expectedRows(timePageHeader)) * Long.BYTES;
        for (int i = 0; i < fieldCount; ++i) {
          final PageHeader value = valuePageHeaders[i];
          if (value != null && !PageIo.isPageDeleted(value, valueDeletions[i])) {
            required += value.getUncompressedSize();
          }
        }
        reserve.accept(required);
        pendingHeader = null;
        final int currentPageIndex = pageIndex++;
        final ByteBuffer timePageData =
            PageIo.decompress(
                timePageHeader,
                timeBuffer,
                timeChunkHeader,
                getDecryptor(),
                encryptParam,
                currentPageIndex);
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
        long ramBytes = (long) times.length * Long.BYTES;
        for (int i = 0; i < fieldCount; ++i) {
          final ValuePageState state = pageStates[i];
          final PageHeader valuePageHeader = valuePageHeaders[i];
          final Chunk valueChunk = valueChunks.get(i);
          if (valuePageHeader == null
              || valueChunk == null
              || valuePageHeader.getUncompressedSize() == 0) {
            // No chunk or an empty page: every cell is null. A page body, if any, must be
            // consumed or its bytes are read as the next header.
            if (valueChunk != null
                && valuePageHeader != null
                && valuePageHeader.getCompressedSize() > 0) {
              PageIo.skipBody(valuePageHeader, valueChunk.getData());
            }
            state.setEmpty();
            continue;
          }
          if (PageIo.isPageDeleted(valuePageHeader, valueDeletions[i])) {
            if (trackPointCounts
                && PageIo.isPageFullyInsideRange(valuePageHeader, startTime, endTime)) {
              recordSkippedDeletedFieldCount(i, PageIo.expectedRows(valuePageHeader));
            }
            PageIo.skipBody(valuePageHeader, valueChunk.getData());
            state.setEmpty();
            continue;
          }

          final ByteBuffer valuePageData =
              PageIo.decompress(
                  valuePageHeader,
                  valueChunk.getData(),
                  valueChunkHeaders[i],
                  getDecryptor(),
                  encryptParam,
                  currentPageIndex);
          ramBytes += valuePageData.remaining();
          state.initAligned(valuePageData, valueChunkHeaders[i].calculateDecoderForNonTimeChunk());
          ramBytes += state.nullBitmap.length;
          if (from > 0) {
            columnKinds[i].skip(state, Math.min(from, state.valuesLeft()));
          }
        }

        currentPageRamBytes = ramBytes;
        if (finishPageLoad()) {
          return true;
        }
        clearPage();
      }
      clearPage();
      return false;
    } catch (final IOException | RuntimeException | Error failure) {
      if (pendingHeader == null) {
        clearPage();
      }
      // A failed pre-decompression reservation leaves the header and all body positions intact.
      throw failure;
    }
  }

  private IDecryptor getDecryptor() {
    if (decryptor == null) {
      decryptor = IDecryptor.getDecryptor(encryptParam);
    }
    return decryptor;
  }

  private void readValuePageHeaders() {
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      if (valueChunk == null || !valueChunk.getData().hasRemaining()) {
        valuePageHeaders[i] = null;
        continue;
      }
      valuePageHeaders[i] =
          PageIo.readPageHeader(
              valueChunk.getData(), valueChunkHeaders[i], valueChunk.getChunkStatistic());
    }
  }

  @Override
  public void close() {
    releaseBuffers();
    for (final ValuePageState state : pageStates) {
      state.release();
    }
    timeChunk.close();
    for (final Chunk valueChunk : valueChunks) {
      if (valueChunk != null) {
        valueChunk.close();
      }
    }
  }

  @Override
  protected void prepareDeletions() {
    timeDeletions.collectDeletedRuns(times, cursor, endRow, timeDeletionRuns);
    for (int i = 0; i < fieldCount; ++i) {
      valueDeletions[i].collectDeletedRuns(times, cursor, endRow, valueDeletionRuns[i]);
    }
  }

  @Override
  protected void buildDroppedRows(final RowRuns droppedRows) {
    if (rowRetention == RowRetention.KEEP_ALL_NULL_ROWS) {
      droppedRows.copyFrom(timeDeletionRuns);
      return;
    }

    if (collectBitmapDrops(droppedRows)) {
      droppedRows.union(timeDeletionRuns);
      return;
    }

    boolean intersectionReady = false;
    for (int field = 0; field < fieldCount; ++field) {
      if (!collectColumnAbsentRuns(field)) {
        droppedRows.copyFrom(timeDeletionRuns);
        return;
      }
      if (!intersectionReady) {
        absentIntersection.copyFrom(columnAbsent);
        intersectionReady = true;
      } else {
        absentIntersection.intersect(columnAbsent);
        if (absentIntersection.isEmpty()) {
          droppedRows.copyFrom(timeDeletionRuns);
          return;
        }
      }
    }

    if (!intersectionReady) {
      droppedRows.add(cursor, endRow);
    } else {
      droppedRows.copyFrom(absentIntersection);
      droppedRows.union(timeDeletionRuns);
    }
  }

  // A row survives if any selected field is present. Combine eight rows at a time instead of
  // materializing and intersecting each column's absent runs. Fall back for partial columns and
  // per-field deletions, which require a different validity mask for each column.
  private boolean collectBitmapDrops(final RowRuns droppedRows) {
    for (int field = 0; field < fieldCount; ++field) {
      final ValuePageState state = pageStates[field];
      if (state.empty) {
        continue;
      }
      if (state.valueCount < endRow || !valueDeletionRuns[field].isEmpty()) {
        return false;
      }
      if (!state.hasNulls) {
        return true;
      }
    }
    for (int index = cursor >>> 3; index <= (endRow - 1) >>> 3; ++index) {
      int present = 0;
      for (int field = 0; field < fieldCount && present != 0xFF; ++field) {
        final ValuePageState state = pageStates[field];
        if (!state.empty) {
          present |= state.nullBitmap[index] & 0xFF;
        }
      }
      if (present == 0xFF) {
        continue;
      }
      final int first = index << 3;
      final int from = Math.max(first, cursor);
      final int to = first + Math.min(8, endRow - first);
      if (present == 0) {
        droppedRows.addCoalesced(from, to);
      } else {
        for (int row = from; row < to; ++row) {
          if ((present & (0x80 >>> (row & 7))) == 0) {
            droppedRows.addCoalesced(row, row + 1);
          }
        }
      }
    }
    return true;
  }

  private boolean collectColumnAbsentRuns(final int field) {
    columnAbsent.clear();
    final ValuePageState state = pageStates[field];
    if (state.empty || state.valueCount <= cursor) {
      columnAbsent.add(cursor, endRow);
      return true;
    }
    final int valueEnd = Math.min(endRow, state.valueCount);
    if (state.hasNulls) {
      state.collectAbsentRuns(cursor, valueEnd, columnAbsent);
    }
    if (valueEnd < endRow) {
      columnAbsent.addCoalesced(valueEnd, endRow);
    }
    columnAbsent.union(valueDeletionRuns[field]);
    return !columnAbsent.isEmpty();
  }

  @Override
  protected void countField(
      final int field, final long[] parsedCounts, final long[] expectedCounts) {
    final ValuePageState state = pageStates[field];
    if (state.empty || state.valueCount <= cursor) {
      return;
    }
    final int from = cursor;
    final int to = Math.min(endRow, state.valueCount);
    final int present = state.countPresent(from, to);
    if (present == 0) {
      return;
    }
    parsedCounts[field] += present;
    final RowRuns deletions = valueDeletionRuns[field];
    if (deletions.isEmpty()) {
      expectedCounts[field] += present;
      return;
    }
    final int deletedPresent =
        state.hasNulls
            ? countPresentInRuns(state, deletions, from, to)
            : deletions.overlapLength(from, to);
    expectedCounts[field] += present - deletedPresent;
  }

  private static int countPresentInRuns(
      final ValuePageState state, final RowRuns deletions, final int from, final int to) {
    int count = 0;
    for (int i = 0, ranges = deletions.size(); i < ranges; ++i) {
      if (deletions.start(i) >= to) {
        break;
      }
      if (deletions.end(i) <= from) {
        continue;
      }
      count +=
          state.countPresent(Math.max(deletions.start(i), from), Math.min(deletions.end(i), to));
    }
    return count;
  }

  @Override
  protected int fieldCount() {
    return fieldCount;
  }

  @Override
  protected void clearPageValues() {
    for (final ValuePageState state : pageStates) {
      state.setEmpty();
    }
  }

  @Override
  protected void fillSegment(final Tablet tablet, final int from, final int count) {
    final int destRowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), destRowIndex, count);
    final Object[] tabletValues = tablet.getValues();

    for (int i = 0; i < fieldCount; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Object columnValues = tabletValues[columnIndex];
      final ValuePageState state = pageStates[i];
      if (state.empty) {
        TabletColumnUtils.markRangeNull(tablet, columnValues, columnIndex, destRowIndex, count);
        continue;
      }

      final int decodable = Math.min(count, state.valuesLeft());
      if (decodable < count) {
        TabletColumnUtils.markRangeNull(
            tablet, columnValues, columnIndex, destRowIndex + decodable, count - decodable);
      }
      if (decodable > 0) {
        final ColumnKind kind = columnKinds[i];
        final RowRuns deletions = valueDeletionRuns[i];
        if (!deletions.isEmpty() && kind.allocatesPerCell()) {
          decodeSkippingDeletedRuns(
              tablet,
              columnValues,
              columnIndex,
              state,
              kind,
              from,
              destRowIndex,
              decodable,
              deletions);
        } else {
          decodeSlice(tablet, columnValues, columnIndex, state, kind, destRowIndex, decodable);
          markDeletedRuns(tablet, columnValues, columnIndex, from, destRowIndex, count, deletions);
        }
      } else {
        markDeletedRuns(
            tablet, columnValues, columnIndex, from, destRowIndex, count, valueDeletionRuns[i]);
      }
    }
    tablet.setRowSize(destRowIndex + count);
  }

  @Override
  protected void skipSegment(final int count) {
    for (int i = 0; i < fieldCount; ++i) {
      final ValuePageState state = pageStates[i];
      if (!state.empty) {
        columnKinds[i].skip(state, Math.min(count, state.valuesLeft()));
      }
    }
  }

  private static void decodeSlice(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final ValuePageState state,
      final ColumnKind kind,
      final int destOffset,
      final int count) {
    if (state.hasNulls) {
      kind.decodeWithNulls(
          state, columnValues, destOffset, count, TabletColumnUtils.nullMarks(tablet, columnIndex));
    } else {
      kind.decode(state, columnValues, destOffset, count);
    }
  }

  private static void decodeSkippingDeletedRuns(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final ValuePageState state,
      final ColumnKind kind,
      final int from,
      final int destRowIndex,
      final int decodable,
      final RowRuns deletions) {
    final int segmentEnd = from + decodable;
    int pos = from;
    for (int i = 0, ranges = deletions.size(); i < ranges; ++i) {
      if (deletions.start(i) >= segmentEnd) {
        break;
      }
      if (deletions.end(i) <= pos) {
        continue;
      }
      final int delStart = Math.max(deletions.start(i), pos);
      final int delEnd = Math.min(deletions.end(i), segmentEnd);
      if (pos < delStart) {
        decodeSlice(
            tablet,
            columnValues,
            columnIndex,
            state,
            kind,
            destRowIndex + (pos - from),
            delStart - pos);
      }
      final int delLen = delEnd - delStart;
      kind.skip(state, delLen);
      TabletColumnUtils.markRangeNull(
          tablet, columnValues, columnIndex, destRowIndex + (delStart - from), delLen);
      pos = delEnd;
    }
    if (pos < segmentEnd) {
      decodeSlice(
          tablet,
          columnValues,
          columnIndex,
          state,
          kind,
          destRowIndex + (pos - from),
          segmentEnd - pos);
    }
  }

  private static void markDeletedRuns(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int from,
      final int destRowIndex,
      final int count,
      final RowRuns deletions) {
    if (deletions.isEmpty()) {
      return;
    }
    final int end = from + count;
    BitMap marks = null;
    final Binary[] binaries = columnValues instanceof Binary[] ? (Binary[]) columnValues : null;
    for (int i = 0, ranges = deletions.size(); i < ranges; ++i) {
      if (deletions.start(i) >= end) {
        break;
      }
      final int start = Math.max(deletions.start(i), from);
      final int stop = Math.min(deletions.end(i), end);
      if (start >= stop) {
        continue;
      }
      if (marks == null) {
        marks = TabletColumnUtils.nullMarks(tablet, columnIndex);
      }
      final int dest = destRowIndex + (start - from);
      final int length = stop - start;
      marks.markRange(dest, length);
      if (binaries != null) {
        Arrays.fill(binaries, dest, dest + length, Binary.EMPTY_VALUE);
      }
    }
  }

  private void recordSkippedTimeDeletedPageCounts() {
    for (int i = 0; i < fieldCount; ++i) {
      final PageHeader valuePageHeader = valuePageHeaders[i];
      if (valuePageHeader != null && valuePageHeader.getUncompressedSize() > 0) {
        recordSkippedDeletedFieldCount(i, PageIo.expectedRows(valuePageHeader));
      }
    }
  }

  private boolean isTimePageNeeded(final PageHeader pageHeader) {
    return PageIo.isPageInRange(pageHeader, startTime, endTime)
        && !PageIo.isPageDeleted(pageHeader, timeDeletions);
  }

  private void skipPageData(final PageHeader timePageHeader) throws IOException {
    PageIo.skipBody(timePageHeader, timeChunk.getData());
    skipValuePageData();
  }

  private void skipValuePageData() throws IOException {
    for (int i = 0; i < fieldCount; ++i) {
      final PageHeader valuePageHeader = valuePageHeaders[i];
      if (valuePageHeader != null) {
        PageIo.skipBody(valuePageHeader, valueChunks.get(i).getData());
      }
    }
  }
}
