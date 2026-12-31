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

import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Keeps the authenticated header across reservation retries without retaining a chunk body.
 *
 * <p>A chunk whose end offset is known can defer both the header and body read until the body is
 * actually needed. In that case one contiguous read covers the header and body; the header is
 * parsed from the beginning of that buffer.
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

  int bodySize() {
    if (header != null) {
      return header.getDataSize();
    }
    // A sequential chunk includes its header in the known range. A small over-reservation is
    // corrected after readBody returns the actual Chunk.
    final long range = endOffset - metadata.getOffsetOfChunkHeader();
    return range > 0 ? (int) range : 0;
  }

  void ensureHeader(final TsFileSequenceReader reader) throws IOException {
    if (header == null) {
      header = reader.readChunkHeader(metadata.getOffsetOfChunkHeader());
    }
  }

  Chunk readBody(final TsFileSequenceReader reader) throws IOException {
    if (header == null && canReadSequentially() && !PageIo.isEncrypted(reader)) {
      final Chunk combined = readSequentialBody(reader);
      if (combined != null) {
        return combined;
      }
    }
    ensureHeader(reader);
    final int length = bodySize();
    final long offset = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    final ByteBuffer body;
    if (sequentialBody) {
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
              : reader.readChunk(offset, length);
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
