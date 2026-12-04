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
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;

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
public final class SeriesChunkDirectTabletReader extends AbstractDirectTabletReader {

  private static final TSFileConfig CONFIG = TSFileDescriptor.getInstance().getConfig();

  private final Chunk chunk;
  private final TSDataType dataType;
  private final ColumnKind columnKind;

  private final boolean hasMods;
  private final ModsOperationUtil.ModsInfo modsInfo;
  private final DeleteIntervals deleteIntervals;

  private final ChunkHeader chunkHeader;
  private final EncryptParameter encryptParam;

  private final AlignedValuePage valuePage = new AlignedValuePage();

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
    this.dataType = dataType;
    this.columnKind = ColumnKind.of(dataType);
    this.hasMods = hasMods;
    this.modsInfo = modsInfo;
    this.deleteIntervals = new DeleteIntervals(chunk.getDeleteIntervalList());
    this.chunkHeader = chunk.getHeader();
    this.encryptParam = chunk.getEncryptParam();
  }

  @Override
  public long binaryValueBytes() {
    return dataType.isBinary() ? valuePage.valueBytes : 0L;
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
    return PageIo.readPageHeader(buffer, chunkHeader, chunk.getChunkStatistic())
        .getUncompressedSize();
  }

  @Override
  public boolean loadNextPage() throws IOException {
    final ByteBuffer buffer = chunk.getData();
    while (buffer.hasRemaining()) {
      final int currentPageIndex = pageIndex++;
      final PageHeader pageHeader =
          PageIo.readPageHeader(buffer, chunkHeader, chunk.getChunkStatistic());

      if (!PageIo.isPageInRange(pageHeader, startTime, endTime)) {
        PageIo.skipBody(pageHeader, buffer);
        clearPage();
        continue;
      }

      final ByteBuffer pageData =
          PageIo.decompress(pageHeader, buffer, chunkHeader, encryptParam, currentPageIndex);

      // A non-aligned page starts with the length of its time part, then the times, then the
      // values. The time part is decoded in full so that the rows outside the parser range can be
      // clipped without touching the values before them.
      final int timeLength = ReadWriteForEncodingUtils.readUnsignedVarInt(pageData);
      final ByteBuffer timeBuffer = pageData.slice();
      timeBuffer.limit(timeLength);
      final ByteBuffer valueBuffer = pageData.slice();
      valueBuffer.position(timeLength);

      decodeTimes(
          timeBuffer,
          Decoder.getDecoderByType(TSEncoding.valueOf(CONFIG.getTimeEncoder()), TSDataType.INT64),
          PageIo.expectedRows(pageHeader));

      if (!clipPageToRange()) {
        clearPage();
        continue;
      }

      valuePage.initSeries(
          valueBuffer, chunkHeader.calculateDecoderForNonTimeChunk(), pageRowCount);
      if (cursor > 0) {
        columnKind.skip(valuePage, Math.min(cursor, valuePage.valuesLeft()));
      }

      currentPageRamBytes = (long) pageRowCount * Long.BYTES + pageData.remaining();
      finishPageLoad();
      return true;
    }

    clearPage();
    return false;
  }

  @Override
  public void close() {
    chunk.close();
  }

  // -------------------------------------------------------------------------
  // Row retention and point counts
  // -------------------------------------------------------------------------

  @Override
  protected boolean hasRowDrops() {
    return rowDropped != null;
  }

  @Override
  protected boolean mayDropRows() {
    return hasMods || !deleteIntervals.isEmpty();
  }

  @Override
  protected boolean isRowDropped(final int row) {
    return rowDropped != null && rowDropped[row];
  }

  @Override
  protected boolean rowSurvives(final int row) {
    return !isCellDeleted(0, times[row]);
  }

  @Override
  protected int fieldCount() {
    return 1;
  }

  @Override
  protected boolean isCellPresent(final int field, final int row) {
    return !valuePage.empty;
  }

  @Override
  protected boolean isCellDeleted(final int field, final long time) {
    return (hasMods && ModsOperationUtil.isDelete(time, modsInfo))
        || (!deleteIntervals.isEmpty() && deleteIntervals.contains(time));
  }

  @Override
  protected void clearPageValues() {
    valuePage.setEmpty();
  }

  @Override
  protected void resetScanCursors() {
    deleteIntervals.reset();
    if (modsInfo != null) {
      modsInfo.setCurrentIndex(0);
    }
  }

  // -------------------------------------------------------------------------
  // Tablet filling
  // -------------------------------------------------------------------------

  @Override
  protected void fillSegment(final Tablet tablet, final int from, final int count) {
    final int rowIndex = tablet.getRowSize();
    System.arraycopy(times, from, tablet.getTimestamps(), rowIndex, count);
    columnKind.decode(valuePage, tablet.getValues()[0], rowIndex, count);
    tablet.setRowSize(rowIndex + count);
  }

  @Override
  protected void skipSegment(final int count) {
    columnKind.skip(valuePage, Math.min(count, valuePage.valuesLeft()));
  }
}
