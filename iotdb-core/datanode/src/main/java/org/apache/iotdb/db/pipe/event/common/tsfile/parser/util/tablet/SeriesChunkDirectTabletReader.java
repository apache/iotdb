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

import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.LongConsumer;

/** Reads a non-aligned series chunk of a tree-model TsFile straight into a tablet. */
public final class SeriesChunkDirectTabletReader extends AbstractDirectTabletReader {

  private final Chunk chunk;
  private final ColumnKind columnKind;
  private final ChunkHeader chunkHeader;
  private final EncryptParameter encryptParam;
  private IDecryptor decryptor;
  private PageHeader pendingHeader;

  private final TimeRangeSet deletions;
  private final TSEncoding timeEncoding;
  private final ValuePageState valuePage = new ValuePageState();

  public SeriesChunkDirectTabletReader(
      final Chunk chunk,
      final TSDataType dataType,
      final long startTime,
      final long endTime,
      final boolean hasMods,
      final ModsOperationUtil.ModsInfo modsInfo,
      final boolean trackPointCounts) {
    super(startTime, endTime, trackPointCounts);
    this.chunk = chunk;
    this.timeEncoding =
        TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder());
    this.columnKind = ColumnKind.of(dataType);
    this.chunkHeader = chunk.getHeader();
    this.encryptParam = chunk.getEncryptParam();
    this.deletions = TimeRangeSet.of(chunk.getDeleteIntervalList(), hasMods ? modsInfo : null);
  }

  @Override
  public long binaryValueBytes() {
    return columnKind == ColumnKind.BINARY ? valuePage.valueBytes : 0L;
  }

  @Override
  public boolean hasNextPage() {
    return pendingHeader != null || chunk.getData().hasRemaining();
  }

  @Override
  public boolean loadNextPage(final LongConsumer reserve) throws IOException {
    clearPage();
    final ByteBuffer buffer = chunk.getData();
    try {
      while (hasNextPage()) {
        if (pendingHeader == null) {
          pendingHeader = PageIo.readPageHeader(buffer, chunkHeader, chunk.getChunkStatistic());
        }
        final PageHeader pageHeader = pendingHeader;

        final boolean inRange = PageIo.isPageInRange(pageHeader, startTime, endTime);
        if (!inRange || PageIo.isPageDeleted(pageHeader, deletions)) {
          if (trackPointCounts
              && inRange
              && PageIo.isPageFullyInsideRange(pageHeader, startTime, endTime)) {
            recordSkippedDeletedFieldCount(0, PageIo.expectedRows(pageHeader));
          }
          PageIo.skipBody(pageHeader, buffer);
          pendingHeader = null;
          ++pageIndex;
          clearPage();
          continue;
        }

        // Keep the parsed headers, body positions and encryption index until admission succeeds.
        final int expectedRows = PageIo.expectedRows(pageHeader);
        final long required =
            (long) pageHeader.getUncompressedSize()
                + (long) Math.max(times.length, expectedRows) * Long.BYTES;
        reserve.accept(required);
        pendingHeader = null;
        final int currentPageIndex = pageIndex++;
        final ByteBuffer pageData =
            PageIo.decompress(
                pageHeader, buffer, chunkHeader, getDecryptor(), encryptParam, currentPageIndex);
        final int timeLength = ReadWriteForEncodingUtils.readUnsignedVarInt(pageData);
        if (timeLength < 0 || timeLength > pageData.remaining()) {
          throw new IOException(
              String.format(
                  DataNodePipeMessages.COMPLETE_PAGE_BODY_EXPECTED_ACTUAL_FMT,
                  "timeLength <= " + pageData.remaining(),
                  timeLength));
        }
        currentPageRamBytes = pageData.remaining();
        final ByteBuffer timeBuffer = pageData.slice(pageData.position(), timeLength);
        pageData.position(pageData.position() + timeLength);
        decodeTimes(
            timeBuffer, Decoder.getDecoderByType(timeEncoding, TSDataType.INT64), expectedRows);

        if (!clipPageToRange()) {
          clearPage();
          continue;
        }

        valuePage.initSeries(pageData, chunkHeader.calculateDecoderForNonTimeChunk(), pageRowCount);
        if (cursor > 0) {
          columnKind.skip(valuePage, Math.min(cursor, valuePage.valuesLeft()));
        }

        currentPageRamBytes += (long) times.length * Long.BYTES;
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
      throw failure;
    }
  }

  private IDecryptor getDecryptor() {
    if (decryptor == null) {
      decryptor = IDecryptor.getDecryptor(encryptParam);
    }
    return decryptor;
  }

  @Override
  public void close() {
    pendingHeader = null;
    decryptor = null;
    releaseBuffers();
    valuePage.release();
    chunk.close();
  }

  @Override
  protected void prepareDeletions() {
    // The series has just one column, so collect directly into the dropped rows below.
  }

  @Override
  protected void buildDroppedRows(final RowRuns droppedRows) {
    deletions.collectDeletedRuns(times, cursor, endRow, droppedRows);
  }

  @Override
  protected void countField(
      final int field, final long[] parsedCounts, final long[] expectedCounts) {
    if (valuePage.empty) {
      return;
    }
    final int present = endRow - cursor;
    parsedCounts[field] += present;
    expectedCounts[field] += remainingKeptRows;
  }

  @Override
  protected int fieldCount() {
    return 1;
  }

  @Override
  protected void clearPageValues() {
    valuePage.setEmpty();
  }

  @Override
  protected void fillSegment(final Tablet tablet, final int from, final int count) {
    final int rowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), rowIndex, count);
    final int decodable = Math.min(count, valuePage.valuesLeft());
    if (decodable > 0) {
      columnKind.decode(valuePage, tablet.getValues()[0], rowIndex, decodable);
    }
    if (decodable < count) {
      TabletColumnUtils.markRangeNull(
          tablet, tablet.getValues()[0], 0, rowIndex + decodable, count - decodable);
    }
    tablet.setRowSize(rowIndex + count);
  }

  @Override
  protected void skipSegment(final int count) {
    columnKind.skip(valuePage, Math.min(count, valuePage.valuesLeft()));
  }
}
