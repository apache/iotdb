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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.query;

import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ByteBufferUtils;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.PageIo;

import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Keeps the authenticated header across reservation retries without retaining a chunk body.
 *
 * <p>A chunk whose end offset is known can defer both the header and body read until the body is
 * actually needed. In that case one contiguous read covers the header and body; the header is
 * parsed from the beginning of that buffer. This is used for chunks that are fully covered by the
 * query time range, where page-window probing is unnecessary.
 */
final class DirectQueryChunk {
  private final ChunkMetadata metadata;
  private final TsFileSequenceReader metadataReader;
  private ChunkHeader header;
  private final long endOffset;
  private final boolean allowGroupHeaderTrailingBytes;
  private boolean sequentialBody;

  private static final int MAX_CHUNK_GROUP_HEADER_BYTES = 64 * 1024;
  private static final long MAX_SEQUENTIAL_CHUNK_BYTES = 16L * 1024 * 1024;
  private static final int MAX_HEADER_PROBES = 64;
  private static final int PROBE_BYTES = 128;
  private static final int MAX_PROBE_BYTES = 4096;
  private static final int MIN_CHUNK_BYTES = 512 * 1024;
  private static final int MIN_PAGE_BYTES = 128 * 1024;

  /**
   * Page probing reads page headers only, so it pays off only when the query window covers a small
   * part of the chunk's time span. Above this fraction the extra header reads plus the fallback
   * risk cost more than reading the chunk sequentially; the probe work is also capped by {@link
   * #MAX_HEADER_PROBES} and {@link #MAX_PROBE_BYTES}.
   */
  private static final double MAX_PROBE_SELECTIVITY = 0.65;

  DirectQueryChunk(final TsFileSequenceReader reader, final ChunkMetadata metadata)
      throws IOException {
    this(metadata, reader.readChunkHeader(metadata.getOffsetOfChunkHeader()), -1L, false, null);
  }

  DirectQueryChunk(final ChunkMetadata metadata, final ChunkHeader header) {
    this(metadata, header, -1L, false, null);
  }

  DirectQueryChunk(
      final ChunkMetadata metadata,
      final ChunkHeader header,
      final long endOffset,
      final boolean allowGroupHeaderTrailingBytes) {
    this(metadata, header, endOffset, allowGroupHeaderTrailingBytes, null);
  }

  DirectQueryChunk(
      final ChunkMetadata metadata,
      final ChunkHeader header,
      final long endOffset,
      final boolean allowGroupHeaderTrailingBytes,
      final TsFileSequenceReader metadataReader) {
    this.metadata = metadata;
    this.header = header;
    this.endOffset = endOffset;
    this.allowGroupHeaderTrailingBytes = allowGroupHeaderTrailingBytes;
    this.metadataReader = metadataReader;
  }

  static DirectQueryChunk sequential(
      final ChunkMetadata metadata,
      final long endOffset,
      final boolean allowGroupHeaderTrailingBytes,
      final TsFileSequenceReader metadataReader) {
    return new DirectQueryChunk(
        metadata, null, endOffset, allowGroupHeaderTrailingBytes, metadataReader);
  }

  static DirectQueryChunk deferred(final ChunkMetadata metadata) {
    final DirectQueryChunk chunk = new DirectQueryChunk(metadata, null, -1L, false);
    chunk.sequentialBody = true;
    return chunk;
  }

  ChunkMetadata metadata() {
    return metadata;
  }

  ChunkHeader header() {
    return header;
  }

  long endOffset() {
    return endOffset;
  }

  /**
   * Returns true when this chunk can read header and body in one contiguous read. The caller must
   * know the exact end offset of the chunk (the next chunk's header offset).
   */
  boolean canReadSequentially() {
    final long offset = metadata.getOffsetOfChunkHeader();
    return header == null && endOffset > offset && endOffset - offset <= Integer.MAX_VALUE;
  }

  /**
   * The contiguous range of pages whose times may overlap the query window, expressed as a slice of
   * the chunk body. {@link #EMPTY} means no page overlaps and {@link #FULL} means the whole body
   * must be read.
   *
   * <p>Value chunks use the time chunk's page ordinals (including empty pages), never their own
   * sparse page statistics, because only the time pages know which rows are in the window.
   *
   * @param firstPage ordinal of the first overlapping page
   * @param lastPage ordinal of the last overlapping page
   * @param scannedPages number of pages scanned while looking for the range, also the probe budget
   * @param byteOffset offset of the first overlapping page in the chunk body
   * @param byteLength total length of the overlapping pages, or -1 for {@link #FULL}
   */
  record InvolvedPages(
      int firstPage, int lastPage, int scannedPages, int byteOffset, int byteLength) {
    static final InvolvedPages EMPTY = new InvolvedPages(-1, -1, 0, 0, 0);
    static final InvolvedPages FULL = new InvolvedPages(-1, -1, 0, 0, -1);

    boolean isEmpty() {
      return byteLength == 0;
    }
  }

  int bodySize(final InvolvedPages pages) {
    if (pages == null || pages == InvolvedPages.FULL) {
      if (header != null) {
        return header.getDataSize();
      }
      // A sequential chunk includes its header in the known range. The small header
      // over-reservation is corrected after readBody returns the actual Chunk.
      final long range = endOffset - metadata.getOffsetOfChunkHeader();
      return range > 0 ? (int) range : 0;
    }
    return pages.byteLength;
  }

  InvolvedPages window(
      final TsFileSequenceReader reader,
      final long start,
      final long end,
      final InvolvedPages timeWindow)
      throws IOException {
    ensureHeader(reader);
    final int size = header.getDataSize();
    if (size <= 0) {
      return InvolvedPages.EMPTY;
    }
    if (timeWindow == InvolvedPages.FULL || timeWindow == InvolvedPages.EMPTY) {
      return timeWindow;
    }
    if (timeWindow == null
        && (start > end || end < metadata.getStartTime() || start > metadata.getEndTime())) {
      return InvolvedPages.EMPTY;
    }
    if (size < MIN_CHUNK_BYTES
        || (timeWindow != null
            && (timeWindow.scannedPages <= 0 || size / timeWindow.scannedPages < MIN_PAGE_BYTES))
        || (header.getChunkType() & 0x3f) != MetaMarker.CHUNK_HEADER
        || (timeWindow == null
            && start <= metadata.getStartTime()
            && end >= metadata.getEndTime())) {
      return InvolvedPages.FULL;
    }
    if (PageIo.isEncrypted(reader)) {
      // A page range starts at a non-zero page ordinal, while the direct readers start their
      // crypto page index at 0. Keep the whole chunk for encrypted files so page authentication
      // still uses the original page index.
      return InvolvedPages.FULL;
    }
    if (timeWindow == null && !isSelectiveEnough(metadata, start, end)) {
      return InvolvedPages.FULL;
    }
    final long base = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    int first = -1;
    int last = -1;
    int from = 0;
    int to = 0;
    int ordinal = 0;

    for (int pos = 0; pos < size; ordinal++) {
      // Bounded probe; fall back for longer variable-size statistics or tiny pages.
      if (ordinal >= (timeWindow == null ? MAX_HEADER_PROBES : timeWindow.lastPage + 1)
          || (ordinal == 1
              && timeWindow == null
              && (header.getChunkType() & 0x80) == 0
              && pos < MIN_PAGE_BYTES)) {
        return InvolvedPages.FULL;
      }
      int length = Math.min(PROBE_BYTES, size - pos);
      PageHeader page;
      int headerBytes;
      while (true) {
        final ByteBuffer probe = reader.readChunk(base + pos, length);
        final int initial = probe.position();
        try {
          page = PageHeader.deserializeFrom(probe, header.getDataType());
          headerBytes = probe.position() - initial;
          break;
        } catch (BufferUnderflowException | IndexOutOfBoundsException e) {
          if (!header.getDataType().isBinary() || length >= Math.min(MAX_PROBE_BYTES, size - pos)) {
            return InvolvedPages.FULL;
          }
          length = Math.min(length * 2, size - pos);
        }
      }
      final long next = (long) pos + headerBytes + page.getCompressedSize();
      if (next <= pos || next > size || page.getCompressedSize() < 0) {
        return InvolvedPages.FULL;
      }
      if (timeWindow == null
          && (page.getStatistics() == null || page.getStartTime() > page.getEndTime())) {
        return InvolvedPages.FULL;
      }
      if (timeWindow == null && page.getStartTime() > end) {
        break;
      }
      if (timeWindow == null
          ? page.getStartTime() <= end && page.getEndTime() >= start
          : ordinal >= timeWindow.firstPage && ordinal <= timeWindow.lastPage) {
        if (first < 0) {
          first = ordinal;
          from = pos;
        }
        last = ordinal;
        to = (int) next;
      }
      pos = (int) next;
      if (timeWindow != null && ordinal == timeWindow.lastPage) {
        ++ordinal;
        break;
      }
    }
    if (timeWindow != null && last != timeWindow.lastPage) {
      return InvolvedPages.FULL;
    }
    if (first < 0) {
      return InvolvedPages.EMPTY;
    }
    if (to - from == size) {
      return InvolvedPages.FULL;
    }
    return new InvolvedPages(first, last, ordinal, from, to - from);
  }

  void ensureHeader(final TsFileSequenceReader reader) throws IOException {
    if (header == null) {
      header = reader.readChunkHeader(metadata.getOffsetOfChunkHeader());
    }
  }

  private static boolean isSelectiveEnough(
      final ChunkMetadata metadata, final long startTime, final long endTime) {
    final long chunkStart = metadata.getStartTime();
    final long chunkEnd = metadata.getEndTime();
    if (chunkEnd <= chunkStart) {
      return false;
    }
    final long clippedStart = Math.max(chunkStart, startTime);
    final long clippedEnd = Math.min(chunkEnd, endTime);
    if (clippedStart > clippedEnd) {
      return false;
    }
    return ((double) clippedEnd - clippedStart) / ((double) chunkEnd - chunkStart)
        <= MAX_PROBE_SELECTIVITY;
  }

  static InvolvedPages[] windows(
      final TsFileSequenceReader reader,
      final DirectQueryChunk[] chunks,
      final long start,
      final long end)
      throws IOException {
    // A gap in the time pages excludes all values, even binary or tiny columns that cannot
    // themselves be clipped. Otherwise either every column uses the same ordinals or none do.
    final InvolvedPages[] result = new InvolvedPages[chunks.length];
    result[0] = chunks[0].window(reader, start, end, null);
    if (result[0].isEmpty()) {
      Arrays.fill(result, InvolvedPages.EMPTY);
      return result;
    }
    if (result[0] == InvolvedPages.FULL) {
      return null;
    }
    int nonEmptyValueColumns = 0;
    for (int i = 1; i < chunks.length; i++) {
      if (chunks[i] != null) {
        chunks[i].ensureHeader(reader);
        if (chunks[i].header.getDataSize() > 0) {
          nonEmptyValueColumns++;
        }
      }
    }
    final long estimatedProbes =
        result[0].scannedPages + (long) nonEmptyValueColumns * (result[0].lastPage + 1);
    if (estimatedProbes > MAX_HEADER_PROBES) {
      return null;
    }

    for (int i = 1; i < chunks.length; i++) {
      if (chunks[i] == null || chunks[i].header.getDataSize() == 0) {
        result[i] = InvolvedPages.EMPTY;
        continue;
      }
      result[i] = chunks[i].window(reader, start, end, result[0]);
      if (result[i] == InvolvedPages.FULL) {
        return null;
      }
    }
    return result;
  }

  Chunk readBody(final TsFileSequenceReader reader, final InvolvedPages window) throws IOException {
    if (header == null
        && (window == null || window == InvolvedPages.FULL)
        && canReadSequentially()
        && !PageIo.isEncrypted(reader)) {
      final Chunk combined = readSequentialBody(reader);
      if (combined != null) {
        return combined;
      }
    }
    ensureHeader(reader);
    final int length = bodySize(window);
    final long offset = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    final ByteBuffer body;
    if (sequentialBody && (window == null || window == InvolvedPages.FULL)) {
      // The final header read leaves the preceding bytes in the buffered input. Continue from the
      // current logical position instead of issuing an overlapping absolute read.
      reader.position(offset);
      body =
          length == 0
              ? ByteBuffer.wrap(ByteBufferUtils.EMPTY_BYTES)
              : reader.readChunk(-1L, length);
    } else {
      body =
          length == 0
              ? ByteBuffer.wrap(ByteBufferUtils.EMPTY_BYTES)
              : reader.readChunk(offset + (window == null ? 0 : window.byteOffset), length);
    }
    return new Chunk(
        header,
        body,
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }

  private Chunk readSequentialBody(final TsFileSequenceReader reader) throws IOException {
    final long offset = metadata.getOffsetOfChunkHeader();
    final long rangeLengthLong = endOffset - offset;
    if (rangeLengthLong <= 0 || rangeLengthLong > Integer.MAX_VALUE) {
      return null;
    }
    final int rangeLength = (int) rangeLengthLong;
    final ChunkHeader probe =
        rangeLengthLong > MAX_SEQUENTIAL_CHUNK_BYTES && metadataReader != null
            ? metadataReader.readChunkHeader(offset)
            : null;
    if (rangeLengthLong > MAX_SEQUENTIAL_CHUNK_BYTES && metadataReader == null) {
      return null;
    }
    final ChunkHeader parsed;
    final int headerSize;
    final int dataSize;
    if (probe == null) {
      final ByteBuffer raw = reader.readChunk(offset, rangeLength);
      final ByteBuffer headerView = raw.duplicate();
      if (!headerView.hasRemaining()) {
        return null;
      }
      final byte chunkType = headerView.get();
      parsed = ChunkHeader.deserializeFrom(ByteBufferUtils.inputStream(headerView), chunkType);
      headerSize = parsed.getSerializedSize();
      dataSize = parsed.getDataSize();
      final int trailingBytes = raw.remaining() - headerSize - dataSize;
      if (headerSize <= 0
          || dataSize < 0
          || trailingBytes < 0
          || (trailingBytes != 0
              && (!allowGroupHeaderTrailingBytes
                  || trailingBytes > MAX_CHUNK_GROUP_HEADER_BYTES))) {
        return null;
      }
      header = parsed;
      final ByteBuffer body = raw.duplicate();
      body.position(headerSize);
      body.limit(headerSize + dataSize);
      return new Chunk(
          parsed,
          body.slice(),
          metadata.getDeleteIntervalList(),
          metadata.getStatistics(),
          reader.getEncryptParam());
    }

    parsed = probe;
    headerSize = parsed.getSerializedSize();
    dataSize = parsed.getDataSize();
    final long expectedEnd = offset + headerSize + dataSize;
    final long trailing = endOffset - expectedEnd;
    if (headerSize <= 0
        || dataSize < 0
        || trailing < 0
        || (trailing != 0
            && (!allowGroupHeaderTrailingBytes || trailing > MAX_CHUNK_GROUP_HEADER_BYTES))) {
      // A batched/compacted group can have a metadata gap much larger than its chunk body.
      // Fall back to independent header/body reads instead of allocating the whole gap.
      return null;
    }
    final ByteBuffer raw = reader.readChunk(offset, rangeLength);
    final ByteBuffer body = raw.duplicate();
    body.position(headerSize);
    body.limit(headerSize + dataSize);
    header = parsed;
    return new Chunk(
        parsed,
        body.slice(),
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }
}
