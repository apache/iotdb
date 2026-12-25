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
import org.apache.iotdb.db.storageengine.load.TsFilePageCorruptionException;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.chunk.ChunkReader;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Page header parsing, decompression, skipping and peak memory estimation helpers. */
public final class PageIo {

  private PageIo() {}

  public static boolean isSinglePageChunk(final ChunkHeader chunkHeader) {
    return (chunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
  }

  /**
   * Returns true if any page of the chunk may overlap the time range. A malformed page is not
   * hidden here: the exception is propagated so the caller fails instead of emitting partial data.
   * This only inspects an already loaded chunk in memory; it does not perform file page I/O.
   */
  public static boolean hasPageInRange(final Chunk chunk, final long startTime, final long endTime)
      throws IOException {
    if (startTime == Long.MIN_VALUE && endTime == Long.MAX_VALUE) {
      return true;
    }
    final Statistics<?> chunkStatistics = chunk.getChunkStatistic();
    if (chunkStatistics != null) {
      // Chunk metadata already carries the whole-chunk time bounds; avoid walking its pages.
      return mayOverlap(chunkStatistics, startTime, endTime);
    }
    final ChunkHeader header = chunk.getHeader();
    if (isSinglePageChunk(header)) {
      // Single-page chunks omit statistics from their page header.
      final Statistics<?> stats = chunk.getChunkStatistic();
      return mayOverlap(stats, startTime, endTime);
    }
    final ByteBuffer buffer = chunk.getData().duplicate();
    buffer.rewind();
    while (buffer.hasRemaining()) {
      final PageHeader page = readPageHeader(buffer, header, null);
      if (page.getUncompressedSize() < 0 || isPageInRange(page, startTime, endTime)) {
        return true;
      }
      skipBody(page, buffer);
    }
    return false;
  }

  /** Whether the file uses page-level or keyed encryption and needs the original page ordinal. */
  public static boolean isEncrypted(final TsFileSequenceReader reader) throws IOException {
    final EncryptParameter encryptParam = reader.getEncryptParam();
    return encryptParam != null && (encryptParam.isTdePageAead() || encryptParam.getKey() != null);
  }

  static PageHeader readPageHeader(
      final ByteBuffer buffer, final ChunkHeader chunkHeader, final Statistics<?> chunkStatistics) {
    return isSinglePageChunk(chunkHeader)
        ? PageHeader.deserializeFrom(buffer, chunkStatistics)
        : PageHeader.deserializeFrom(buffer, chunkHeader.getDataType());
  }

  /**
   * The number of rows the page declares, or 0 when its header carries no statistics. This is a
   * hint, not a guarantee: single-page chunks keep their statistics in the chunk header, and old
   * files may omit page statistics entirely.
   */
  static int expectedRows(final PageHeader pageHeader) {
    final Statistics<?> statistics = pageHeader.getStatistics();
    if (statistics == null || statistics.getCount() <= 0) {
      return 0;
    }
    return statistics.getCount() > Integer.MAX_VALUE
        ? Integer.MAX_VALUE
        : (int) statistics.getCount();
  }

  static boolean isPageInRange(
      final PageHeader pageHeader, final long startTime, final long endTime) {
    if (pageHeader.getUncompressedSize() == 0) {
      return false;
    }
    return mayOverlap(pageHeader.getStatistics(), startTime, endTime);
  }

  private static boolean mayOverlap(
      final Statistics<?> statistics, final long startTime, final long endTime) {
    return statistics == null
        || statistics.getCount() <= 0
        || statistics.getStartTime() > statistics.getEndTime()
        || (statistics.getEndTime() >= startTime && statistics.getStartTime() <= endTime);
  }

  static boolean isPageFullyInsideRange(
      final PageHeader pageHeader, final long startTime, final long endTime) {
    final Statistics<?> statistics = pageHeader.getStatistics();
    return statistics != null
        && statistics.getCount() > 0
        && statistics.getStartTime() >= startTime
        && statistics.getEndTime() <= endTime;
  }

  /** Whether a column's delete intervals or modifications cover the whole page. */
  static boolean isPageDeleted(final PageHeader pageHeader, final TimeRangeSet deletions) {
    if (deletions.isEmpty()) {
      return false;
    }
    final Statistics<?> statistics = pageHeader.getStatistics();
    return statistics != null
        && statistics.getCount() > 0
        && deletions.covers(statistics.getStartTime(), statistics.getEndTime());
  }

  static ByteBuffer decompress(
      final PageHeader pageHeader,
      final ByteBuffer buffer,
      final ChunkHeader chunkHeader,
      final IDecryptor decryptor,
      final EncryptParameter encryptParam,
      final int pageIndex)
      throws IOException {
    try {
      return ChunkReader.deserializePageData(
          pageHeader, buffer, chunkHeader, decryptor, encryptParam, pageIndex);
    } catch (final IOException | RuntimeException e) {
      throw new TsFilePageCorruptionException(e);
    }
  }

  static void skipBody(final PageHeader pageHeader, final ByteBuffer buffer) throws IOException {
    final int compressedSize = pageHeader.getCompressedSize();
    if (compressedSize < 0 || compressedSize > buffer.remaining()) {
      throw new IOException(
          String.format(
              DataNodePipeMessages.COMPLETE_PAGE_BODY_EXPECTED_ACTUAL_FMT,
              "compressedSize <= " + buffer.remaining(),
              compressedSize));
    }
    buffer.position(buffer.position() + compressedSize);
  }

  /**
   * Estimates the peak RAM of a chunk without decompressing it. A time chunk is also held as a
   * decoded {@code long[]}.
   */
  public static long estimatePageBytes(final Chunk chunk, final boolean isTimeChunk) {
    final ByteBuffer buffer = chunk.getData().duplicate();
    buffer.rewind();
    final long fallbackBytes = buffer.limit();
    if (!buffer.hasRemaining()) {
      return 0;
    }
    long maxPageBytes = 0;
    try {
      final ChunkHeader header = chunk.getHeader();
      final boolean singlePageChunk = isSinglePageChunk(header);
      while (buffer.hasRemaining()) {
        final PageHeader pageHeader = readPageHeader(buffer, header, chunk.getChunkStatistic());
        long pageBytes = pageHeader.getUncompressedSize();
        if (isTimeChunk) {
          pageBytes = Math.max(pageBytes, (long) expectedRows(pageHeader) * Long.BYTES);
        }
        maxPageBytes = Math.max(maxPageBytes, pageBytes);
        skipBody(pageHeader, buffer);
        if (pageHeader.getUncompressedSize() < 0 || (singlePageChunk && buffer.hasRemaining())) {
          return Math.max(maxPageBytes, fallbackBytes);
        }
      }
      return maxPageBytes > 0 ? maxPageBytes : fallbackBytes;
    } catch (final IOException | RuntimeException e) {
      return Math.max(maxPageBytes, fallbackBytes);
    }
  }
}
