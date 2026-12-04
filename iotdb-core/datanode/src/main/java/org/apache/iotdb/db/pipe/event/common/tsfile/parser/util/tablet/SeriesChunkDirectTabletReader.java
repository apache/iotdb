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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Reads the pages of a non-aligned series chunk of a tree-model TsFile and decodes them straight
 * into the single value column of a {@link Tablet}.
 *
 * <p>A page of a non-aligned chunk holds the time values and the value values in one body: an
 * unsigned varint gives the length of the time part, which is followed by the encoded values. There
 * is no null bitmap, because a non-aligned series stores no null: a point either exists or it does
 * not, and the points deleted by the modifications or by the delete intervals of the chunk are
 * dropped from the tablet instead of being marked null.
 */
public final class SeriesChunkDirectTabletReader implements TabletPageReader {

  private static final TSFileConfig CONFIG = TSFileDescriptor.getInstance().getConfig();

  private final Chunk chunk;
  private final TSDataType dataType;
  private final ColumnKind columnKind;
  private final long startTime;
  private final long endTime;

  private final boolean hasMods;
  private final ModsOperationUtil.ModsInfo modsInfo;
  private final DeleteIntervals deleteIntervals;
  private final boolean trackPointCounts;

  private final ChunkHeader chunkHeader;
  private final EncryptParameter encryptParam;
  private final boolean singlePageChunk;

  /** The decoded times of the current page. It starts empty and is grown by the first page. */
  private long[] times = new long[0];

  private int pageRowCount;
  private int cursor;
  private int endRow;
  private long currentPageRamBytes;
  private int pageIndex;

  private final AlignedValuePage valuePage = new AlignedValuePage();

  /** The rows of the current page that are deleted, or null when every row of the page is kept. */
  private boolean[] rowDropped;

  /** The per-page point counts reported to the parser metrics, only tracked when asked for. */
  private final long[] parsedCounts = new long[1];

  private final long[] expectedCounts = new long[1];
  private boolean trackCounts;

  public SeriesChunkDirectTabletReader(
      final Chunk chunk,
      final TSDataType dataType,
      final long startTime,
      final long endTime,
      final boolean hasMods,
      final ModsOperationUtil.ModsInfo modsInfo,
      final boolean trackPointCounts) {
    this.chunk = chunk;
    this.dataType = dataType;
    this.columnKind = ColumnKind.of(dataType);
    this.startTime = startTime;
    this.endTime = endTime;
    this.hasMods = hasMods;
    this.modsInfo = modsInfo;
    this.deleteIntervals = new DeleteIntervals(chunk.getDeleteIntervalList());
    this.trackPointCounts = trackPointCounts;

    this.chunkHeader = chunk.getHeader();
    this.singlePageChunk =
        (chunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
    this.encryptParam = chunk.getEncryptParam();
  }

  @Override
  public boolean hasCurrentRow() {
    return cursor < endRow;
  }

  @Override
  public int remainingRows() {
    return endRow - cursor;
  }

  @Override
  public int pageRowCount() {
    return pageRowCount;
  }

  @Override
  public long binaryValueBytes() {
    return dataType.isBinary() ? valuePage.valueBytes : 0L;
  }

  @Override
  public long currentPageRamBytes() {
    return currentPageRamBytes;
  }

  @Override
  public boolean hasNextPage() {
    return chunk.getData().hasRemaining();
  }

  @Override
  public long peekNextPageBytes() {
    final ByteBuffer buffer = chunk.getData().duplicate();
    if (!buffer.hasRemaining()) {
      return 0L;
    }
    final PageHeader pageHeader =
        singlePageChunk
            ? PageHeader.deserializeFrom(buffer, chunk.getChunkStatistic())
            : PageHeader.deserializeFrom(buffer, chunkHeader.getDataType());
    return pageHeader.getUncompressedSize();
  }

  @Override
  public long[] parsedCounts() {
    return trackCounts ? parsedCounts : null;
  }

  @Override
  public long[] expectedCounts() {
    return trackCounts ? expectedCounts : null;
  }

  @Override
  public boolean loadNextPage() throws IOException {
    final ByteBuffer buffer = chunk.getData();
    while (buffer.hasRemaining()) {
      final int currentPageIndex = pageIndex++;
      final PageHeader pageHeader =
          singlePageChunk
              ? PageHeader.deserializeFrom(buffer, chunk.getChunkStatistic())
              : PageHeader.deserializeFrom(buffer, chunkHeader.getDataType());

      if (!isPageNeeded(pageHeader)) {
        buffer.position(buffer.position() + pageHeader.getCompressedSize());
        clearPage();
        continue;
      }

      final IDecryptor decryptor = IDecryptor.getDecryptor(encryptParam);
      final ByteBuffer pageData =
          ChunkReader.deserializePageData(
              pageHeader, buffer, chunkHeader, decryptor, encryptParam, currentPageIndex);

      // A non-aligned page starts with the length of its time part, then the times, then the
      // values. The time part is decoded in full so that the rows outside the parser range can be
      // clipped without touching the values before them.
      final int timeLength = ReadWriteForEncodingUtils.readUnsignedVarInt(pageData);
      final ByteBuffer timeBuffer = pageData.slice();
      timeBuffer.limit(timeLength);
      final ByteBuffer valueBuffer = pageData.slice();
      valueBuffer.position(timeLength);

      decodeTimes(timeBuffer, pageHeader);
      final int from = firstRowAtOrAfter(startTime);
      final int to = firstRowAfter(endTime);
      if (from >= to) {
        clearPage();
        continue;
      }

      valuePage.initSeries(
          valueBuffer, chunkHeader.calculateDecoderForNonTimeChunk(), pageRowCount);
      if (from > 0) {
        columnKind.skip(valuePage, Math.min(from, valuePage.valuesLeft()));
      }

      cursor = from;
      endRow = to;
      currentPageRamBytes = (long) pageRowCount * Long.BYTES + pageData.remaining();
      resetScanCursors();
      rowDropped = computeRowDropped();
      trackCounts = trackPointCounts;
      if (trackCounts) {
        countPagePoints();
      }
      resetScanCursors();
      return true;
    }

    clearPage();
    return false;
  }

  @Override
  public void fillTablet(final Tablet tablet, final int maxRows) {
    if (rowDropped == null) {
      final int count = Math.min(endRow - cursor, maxRows);
      if (count <= 0) {
        return;
      }
      fillRows(tablet, cursor, count);
      cursor += count;
      return;
    }

    int remainingRows = maxRows;
    while (cursor < endRow && remainingRows > 0) {
      final int segmentStart = nextKeptRow(cursor);
      if (segmentStart > cursor) {
        columnKind.skip(valuePage, Math.min(segmentStart - cursor, valuePage.valuesLeft()));
        cursor = segmentStart;
      }
      if (cursor >= endRow) {
        break;
      }
      final int segmentEnd = nextDroppedRow(cursor, Math.min(endRow, cursor + remainingRows));
      fillRows(tablet, cursor, segmentEnd - cursor);
      remainingRows -= segmentEnd - cursor;
      cursor = segmentEnd;
    }
  }

  @Override
  public void close() {
    chunk.close();
  }

  // -------------------------------------------------------------------------
  // Page decoding
  // -------------------------------------------------------------------------

  private boolean isPageNeeded(final PageHeader pageHeader) {
    if (pageHeader.getUncompressedSize() == 0) {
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
    return statistics.getEndTime() >= startTime && statistics.getStartTime() <= endTime;
  }

  private void decodeTimes(final ByteBuffer timeBuffer, final PageHeader pageHeader)
      throws IOException {
    final Decoder timeDecoder =
        Decoder.getDecoderByType(TSEncoding.valueOf(CONFIG.getTimeEncoder()), TSDataType.INT64);
    if (pageHeader.getStatistics() != null) {
      final int expected = (int) pageHeader.getStatistics().getCount();
      if (times.length < expected) {
        times = new long[expected];
      }
    }
    int count = 0;
    while (timeDecoder.hasNext(timeBuffer)) {
      if (count == times.length) {
        times = Arrays.copyOf(times, Math.max(1024, times.length << 1));
      }
      times[count++] = timeDecoder.readLong(timeBuffer);
    }
    pageRowCount = count;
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

  private void clearPage() {
    pageRowCount = 0;
    cursor = 0;
    endRow = 0;
    currentPageRamBytes = 0;
    rowDropped = null;
    trackCounts = false;
    valuePage.setEmpty();
  }

  // -------------------------------------------------------------------------
  // Deletion handling and point counts
  // -------------------------------------------------------------------------

  private boolean[] computeRowDropped() {
    if (!hasMods && deleteIntervals.isEmpty()) {
      return null;
    }
    boolean[] dropped = null;
    for (int row = 0; row < pageRowCount; ++row) {
      if (isDropped(row)) {
        if (dropped == null) {
          dropped = new boolean[pageRowCount];
        }
        dropped[row] = true;
      }
    }
    return dropped;
  }

  private boolean isDropped(final int row) {
    final long time = times[row];
    return (hasMods && ModsOperationUtil.isDelete(time, modsInfo))
        || (!deleteIntervals.isEmpty() && deleteIntervals.contains(time));
  }

  private void countPagePoints() {
    parsedCounts[0] = 0;
    expectedCounts[0] = 0;
    for (int row = cursor; row < endRow; ++row) {
      ++parsedCounts[0];
      if (!isDropped(row)) {
        ++expectedCounts[0];
      }
    }
  }

  private void resetScanCursors() {
    deleteIntervals.reset();
    if (modsInfo != null) {
      modsInfo.setCurrentIndex(0);
    }
  }

  // -------------------------------------------------------------------------
  // Tablet filling
  // -------------------------------------------------------------------------

  private int nextKeptRow(final int from) {
    int row = from;
    while (row < endRow && isDropped(row)) {
      ++row;
    }
    return row;
  }

  private int nextDroppedRow(final int from, final int limit) {
    int row = from + 1;
    while (row < limit && !isDropped(row)) {
      ++row;
    }
    return row;
  }

  /** Copies the times and decodes the values of a contiguous run of kept rows into the tablet. */
  private void fillRows(final Tablet tablet, final int from, final int count) {
    final int rowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), rowIndex, count);
    columnKind.decode(valuePage, tablet.getValues()[0], rowIndex, count);
    tablet.setRowSize(rowIndex + count);
  }
}
