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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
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

  private static final VarHandle BITMAP_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final int[] EMPTY_INTS = new int[0];
  private final boolean hasAnyValueDeletions;
  private final RowRetention rowRetention;

  private final Chunk timeChunk;
  private final List<Chunk> valueChunks;
  private final TSDataType[] fieldDataTypes;
  private final TSDataType[] valueDataTypes;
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
  private final int[] activeFields;
  private int activeCount;
  private boolean pageHasValueDeletions;
  private boolean pageDenseNoDeletions;
  private final int[] binaryFields;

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
    this.fieldDataTypes = new TSDataType[fieldCount];
    this.valueDataTypes = new TSDataType[fieldCount];

    this.timeChunkHeader = timeChunk.getHeader();
    this.encryptParam = timeChunk.getEncryptParam();
    this.timeDeletions =
        TimeRangeSet.of(timeChunk.getDeleteIntervalList(), hasMods ? timeModsInfo : null);

    this.valueChunkHeaders = new ChunkHeader[fieldCount];
    this.valueDeletions = new TimeRangeSet[fieldCount];
    this.valueDeletionRuns = new RowRuns[fieldCount];
    this.pageStates = new ValuePageState[fieldCount];
    this.activeFields = new int[fieldCount];
    this.valuePageHeaders = new PageHeader[fieldCount];
    this.columnKinds = new ColumnKind[fieldCount];

    boolean anyDeleted = false;
    int binaryCount = 0;
    final boolean hasFieldMods = hasMods && fieldModsInfos != null && !fieldModsInfos.isEmpty();
    for (int i = 0; i < fieldCount; ++i) {
      final Chunk valueChunk = valueChunks.get(i);
      valueChunkHeaders[i] = valueChunk == null ? null : valueChunk.getHeader();
      valueDeletions[i] =
          TimeRangeSet.of(
              valueChunk == null ? null : valueChunk.getDeleteIntervalList(),
              hasFieldMods && i < fieldModsInfos.size() ? fieldModsInfos.get(i) : null);
      anyDeleted |= !valueDeletions[i].isEmpty();
      valueDeletionRuns[i] = new RowRuns();
      pageStates[i] = new ValuePageState();
      this.fieldDataTypes[i] = fieldDataTypes.get(i);
      valueDataTypes[i] =
          this.fieldDataTypes[i] == TSDataType.VARIANT && valueChunk != null
              ? valueChunkHeaders[i].getDataType()
              : this.fieldDataTypes[i];
      if (valueChunk == null && this.fieldDataTypes[i] == TSDataType.VARIANT) {
        // An all-null VARIANT column has no physical chunk type to decode.
        columnKinds[i] = null;
      } else {
        // Even absent chunks must reject unsupported non-VARIANT schema types.
        columnKinds[i] = ColumnKind.of(valueDataTypes[i]);
      }
      if (this.fieldDataTypes[i] == TSDataType.VARIANT || columnKinds[i] == ColumnKind.BINARY) {
        ++binaryCount;
      }
    }
    hasAnyValueDeletions = anyDeleted;
    if (binaryCount == 0) {
      binaryFields = EMPTY_INTS;
    } else {
      binaryFields = new int[binaryCount];
      int write = 0;
      for (int i = 0; i < fieldCount; ++i) {
        if (this.fieldDataTypes[i] == TSDataType.VARIANT || columnKinds[i] == ColumnKind.BINARY) {
          binaryFields[write++] = i;
        }
      }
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
    for (final int field : binaryFields) {
      bytes += pageStates[field].valueBytes;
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
    clearPage();
    final ByteBuffer timeBuffer = timeChunk.getData();
    try {
      while (hasNextPage()) {
        if (pendingHeader == null) {
          final PageHeader header =
              PageIo.readPageHeader(timeBuffer, timeChunkHeader, timeChunk.getChunkStatistic());
          readValuePageHeaders();
          pendingHeader = header;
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
          if (value != null && !isValuePageDeleted(value, timePageHeader, i)) {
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
            // No chunk or an empty page: every cell is null. The TsFile page format encodes an
            // empty
            // page as a single uncompressed-size varint, so it has no compressed body to consume.
            state.setEmpty();
            continue;
          }
          if (isValuePageDeleted(valuePageHeader, timePageHeader, i)) {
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

  private boolean isValuePageDeleted(
      final PageHeader value, final PageHeader time, final int field) {
    if (!hasAnyValueDeletions) {
      return false;
    }
    // Time bounds prove coverage but cannot supply the number of present cells.
    return value.getStatistics() == null
        ? !trackPointCounts && PageIo.isPageDeleted(time, valueDeletions[field])
        : PageIo.isPageDeleted(value, valueDeletions[field]);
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
    pendingHeader = null;
    Arrays.fill(valuePageHeaders, null);
    decryptor = null;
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
    activeCount = 0;
    boolean anyValueDeletionsInPage = false;
    boolean allDenseAndComplete = fieldCount > 0;
    for (int i = 0; i < fieldCount; ++i) {
      final ValuePageState state = pageStates[i];
      if (state.empty || state.valueCount <= cursor) {
        allDenseAndComplete = false;
        continue;
      }
      activeFields[activeCount++] = i;
      if (state.hasNulls || state.valueCount < pageRowCount) {
        allDenseAndComplete = false;
      }
      if (hasAnyValueDeletions && !valueDeletions[i].isEmpty()) {
        valueDeletions[i].collectDeletedRuns(times, cursor, endRow, valueDeletionRuns[i]);
        if (!valueDeletionRuns[i].isEmpty()) {
          anyValueDeletionsInPage = true;
          allDenseAndComplete = false;
        }
      }
    }
    pageHasValueDeletions = anyValueDeletionsInPage;
    pageDenseNoDeletions = allDenseAndComplete;
  }

  @Override
  protected void buildDroppedRows(final RowRuns droppedRows) {
    if (rowRetention == RowRetention.KEEP_ALL_NULL_ROWS || pageDenseNoDeletions) {
      droppedRows.copyFrom(timeDeletionRuns);
      return;
    }

    if (tryCollectBitmapDrops(droppedRows)) {
      droppedRows.union(timeDeletionRuns);
      return;
    }

    for (int i = 0; i < activeCount; ++i) {
      collectColumnAbsentRuns(activeFields[i]);
      if (i == 0) {
        absentIntersection.copyFrom(columnAbsent);
      } else {
        absentIntersection.intersect(columnAbsent);
      }
      if (absentIntersection.isEmpty()) {
        droppedRows.copyFrom(timeDeletionRuns);
        return;
      }
    }
    droppedRows.copyFrom(absentIntersection);
    droppedRows.union(timeDeletionRuns);
  }

  /**
   * Fills {@code droppedRows} from the per-column null bitmaps when every active column is dense
   * and has no field deletions.
   *
   * @return true when the bitmaps covered the page, false when the caller must use the slower
   *     column-interval fallback (a column has fewer values than the clipped page or has field
   *     deletions)
   */
  private boolean tryCollectBitmapDrops(final RowRuns droppedRows) {
    if (activeCount == 0) {
      droppedRows.add(cursor, endRow);
      return true;
    }
    boolean needsRuns = false;
    for (int i = 0; i < activeCount; ++i) {
      final int field = activeFields[i];
      final ValuePageState state = pageStates[field];
      final boolean hasFieldDeletions =
          pageHasValueDeletions && !valueDeletionRuns[field].isEmpty();
      if (state.valueCount >= endRow && !hasFieldDeletions && !state.hasNulls) {
        return true;
      }
      if (state.valueCount < endRow || hasFieldDeletions) {
        needsRuns = true;
      }
    }
    if (needsRuns) {
      return false;
    }
    int index = cursor >>> 3;
    if ((cursor & 7) != 0) {
      collectByte(droppedRows, index++);
    }
    final int fullBytes = endRow >>> 3;
    while (index + Long.BYTES <= fullBytes) {
      long present = 0L;
      for (int i = 0; i < activeCount && present != -1L; ++i) {
        present |= (long) BITMAP_LONG.get(pageStates[activeFields[i]].nullBitmap, index);
      }
      if (present != -1L) {
        appendAbsentRuns(droppedRows, ~present, index << 3);
      }
      index += Long.BYTES;
    }
    while (index <= (endRow - 1) >>> 3) {
      collectByte(droppedRows, index++);
    }
    return true;
  }

  private void collectByte(final RowRuns droppedRows, final int byteIndex) {
    int present = 0;
    for (int activeIndex = 0; activeIndex < activeCount && present != 0xFF; ++activeIndex) {
      present |= pageStates[activeFields[activeIndex]].nullBitmap[byteIndex] & 0xFF;
    }
    if (present != 0xFF) {
      appendBitmapDrops(droppedRows, present, byteIndex << 3, cursor, endRow);
    }
  }

  static void appendAbsentRuns(final RowRuns drops, long absent, final int base) {
    while (absent != 0L) {
      final int start = Long.numberOfLeadingZeros(absent);
      final int end = start + Long.numberOfLeadingZeros(~(absent << start));
      drops.addCoalesced(base + start, base + end);
      // Java masks shift distances, so >>> 64 would leave the word unchanged.
      if (end == Long.SIZE) {
        return;
      }
      absent &= -1L >>> end;
    }
  }

  static void appendBitmapDrops(
      final RowRuns droppedRows, final int present, final int first, final int from, final int to) {
    final int start = Math.max(first, from);
    final int end = first + Math.min(8, to - first);
    if (present == 0) {
      droppedRows.addCoalesced(start, end);
      return;
    }
    // Page bitmaps are MSB first. Align absent bits with the high bit of an int and consume
    // whole runs in row order, excluding any padding and rows outside the clipped page.
    int absent = (~present & (0xFF >>> (start - first)) & (0xFF << (8 - (end - first)))) << 24;
    while (absent != 0) {
      final int offset = Integer.numberOfLeadingZeros(absent);
      final int length = Integer.numberOfLeadingZeros(~(absent << offset));
      droppedRows.addCoalesced(first + offset, first + offset + length);
      absent &= -1 >>> (offset + length);
    }
  }

  private void collectColumnAbsentRuns(final int field) {
    columnAbsent.clear();
    final ValuePageState state = pageStates[field];
    final int valueEnd = Math.min(endRow, state.valueCount);
    if (state.hasNulls) {
      state.collectAbsentRuns(cursor, valueEnd, columnAbsent);
    }
    if (valueEnd < endRow) {
      columnAbsent.addCoalesced(valueEnd, endRow);
    }
    if (pageHasValueDeletions) {
      columnAbsent.union(valueDeletionRuns[field]);
    }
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
    if (!hasAnyValueDeletions || deletions.isEmpty()) {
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
    pageHasValueDeletions = false;
    pageDenseNoDeletions = false;
    for (int i = 0; i < fieldCount; ++i) {
      pageStates[i].setEmpty();
      if (hasAnyValueDeletions) {
        valueDeletionRuns[i].clear();
      }
    }
  }

  @Override
  protected void fillSegment(final Tablet tablet, final int from, final int count) {
    final int destRowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), destRowIndex, count);
    final Object[] tabletValues = tablet.getValues();

    if (pageDenseNoDeletions) {
      for (int i = 0; i < fieldCount; ++i) {
        if (fieldDataTypes[i] == TSDataType.VARIANT) {
          columnKinds[i].decodeVariant(
              pageStates[i],
              tabletValues[deviceIdSize + i],
              destRowIndex,
              count,
              valueDataTypes[i],
              null);
        } else {
          columnKinds[i].decode(pageStates[i], tabletValues[deviceIdSize + i], destRowIndex, count);
        }
      }
      tablet.setRowSize(destRowIndex + count);
      return;
    }

    for (int i = 0; i < fieldCount; ++i) {
      final int columnIndex = deviceIdSize + i;
      final Object columnValues = tabletValues[columnIndex];
      final ValuePageState state = pageStates[i];
      final int decodable = Math.min(count, state.valuesLeft());
      if (decodable < count) {
        TabletColumnUtils.markRangeNull(
            tablet, columnValues, columnIndex, destRowIndex + decodable, count - decodable);
        if (decodable == 0) {
          continue;
        }
      }
      final ColumnKind kind = columnKinds[i];
      final RowRuns deletions = valueDeletionRuns[i];
      if (!pageHasValueDeletions || deletions.isEmpty()) {
        decodeSlice(
            tablet,
            columnValues,
            columnIndex,
            state,
            kind,
            fieldDataTypes[i],
            valueDataTypes[i],
            destRowIndex,
            decodable);
      } else if (fieldDataTypes[i] == TSDataType.VARIANT || kind.allocatesPerCell()) {
        decodeSkippingDeletedRuns(
            tablet,
            columnValues,
            columnIndex,
            state,
            kind,
            fieldDataTypes[i],
            valueDataTypes[i],
            from,
            destRowIndex,
            decodable,
            deletions);
      } else {
        decodeSlice(
            tablet,
            columnValues,
            columnIndex,
            state,
            kind,
            fieldDataTypes[i],
            valueDataTypes[i],
            destRowIndex,
            decodable);
        markDeletedRuns(
            tablet, columnValues, columnIndex, from, destRowIndex, decodable, deletions);
      }
    }
    tablet.setRowSize(destRowIndex + count);
  }

  @Override
  protected void skipSegment(final int count) {
    for (int i = 0; i < activeCount; ++i) {
      final int field = activeFields[i];
      final ValuePageState state = pageStates[field];
      columnKinds[field].skip(state, Math.min(count, state.valuesLeft()));
    }
  }

  private static void decodeSlice(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final ValuePageState state,
      final ColumnKind kind,
      final TSDataType fieldDataType,
      final TSDataType valueDataType,
      final int destOffset,
      final int count) {
    if (fieldDataType == TSDataType.VARIANT) {
      kind.decodeVariant(
          state,
          columnValues,
          destOffset,
          count,
          valueDataType,
          state.hasNulls ? TabletColumnUtils.nullMarks(tablet, columnIndex) : null);
      return;
    }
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
      final TSDataType fieldDataType,
      final TSDataType valueDataType,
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
            fieldDataType,
            valueDataType,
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
          fieldDataType,
          valueDataType,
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
