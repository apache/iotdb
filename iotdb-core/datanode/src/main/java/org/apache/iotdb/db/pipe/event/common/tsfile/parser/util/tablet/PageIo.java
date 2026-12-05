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

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.IDecryptor;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.chunk.ChunkReader;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * The page header, decompression and page size helpers shared by the direct tablet readers.
 *
 * <p>An aligned chunk and a non-aligned chunk store their pages with the same header, so reading a
 * page, deciding whether it overlaps the parsed range, skipping its body and estimating its memory
 * are the same for the two layouts; only the body of a page differs.
 */
final class PageIo {

  private PageIo() {}

  static boolean isSinglePageChunk(final ChunkHeader chunkHeader) {
    return (chunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
  }

  /**
   * Reads the next page header of the chunk. A chunk that holds a single page stores the page
   * statistics in the chunk statistics instead of the header, so the header has to be read with the
   * chunk statistics in that case.
   */
  static PageHeader readPageHeader(
      final ByteBuffer buffer, final ChunkHeader chunkHeader, final Statistics<?> chunkStatistics) {
    return isSinglePageChunk(chunkHeader)
        ? PageHeader.deserializeFrom(buffer, chunkStatistics)
        : PageHeader.deserializeFrom(buffer, chunkHeader.getDataType());
  }

  /** The number of rows the page declares, or 0 when its header carries no statistics. */
  static int expectedRows(final PageHeader pageHeader) {
    final Statistics<?> statistics = pageHeader.getStatistics();
    return statistics == null ? 0 : (int) statistics.getCount();
  }

  /**
   * Whether the page has at least one row in {@code [startTime, endTime]}. A page without
   * statistics, or with an empty body, cannot be pruned by its header and is kept so that the
   * caller decodes it and clips its rows.
   */
  static boolean isPageInRange(
      final PageHeader pageHeader, final long startTime, final long endTime) {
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
    return statistics.getEndTime() >= startTime && statistics.getStartTime() <= endTime;
  }

  /** Decompresses the body of a page that the caller is about to decode. */
  static ByteBuffer decompress(
      final PageHeader pageHeader,
      final ByteBuffer buffer,
      final ChunkHeader chunkHeader,
      final EncryptParameter encryptParam,
      final int pageIndex)
      throws IOException {
    return ChunkReader.deserializePageData(
        pageHeader,
        buffer,
        chunkHeader,
        IDecryptor.getDecryptor(encryptParam),
        encryptParam,
        pageIndex);
  }

  /** Skips the compressed body of a page without decompressing it. */
  static void skipBody(final PageHeader pageHeader, final ByteBuffer buffer) {
    buffer.position(buffer.position() + pageHeader.getCompressedSize());
  }

  /**
   * The memory the pages of a chunk occupy once decompressed, which is the largest page of the
   * chunk: the pages are decoded one at a time, so the peak is not their sum. The pages are walked
   * by their headers only, without decompressing any of them, and the chunk data is not consumed.
   */
  static long estimatePageBytes(final Chunk chunk) {
    final ByteBuffer buffer = chunk.getData().duplicate();
    buffer.rewind();
    if (!buffer.hasRemaining()) {
      return 0;
    }
    try {
      final ChunkHeader header = chunk.getHeader();
      final boolean singlePageChunk = isSinglePageChunk(header);
      long maxPageBytes = 0;
      while (buffer.hasRemaining()) {
        final PageHeader pageHeader = readPageHeader(buffer, header, chunk.getChunkStatistic());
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
}
