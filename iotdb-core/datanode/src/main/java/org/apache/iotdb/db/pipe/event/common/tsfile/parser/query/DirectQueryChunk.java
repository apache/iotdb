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

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

/** Keeps the authenticated header across reservation retries without retaining a chunk body. */
record DirectQueryChunk(ChunkMetadata metadata, ChunkHeader header) {
  DirectQueryChunk(final TsFileSequenceReader reader, final ChunkMetadata metadata)
      throws IOException {
    this(metadata, reader.readChunkHeader(metadata.getOffsetOfChunkHeader()));
  }

  private static final int MAX_HEADER_PROBES = 64;
  private static final int PROBE_BYTES = 128;
  private static final int MIN_PAGE_BYTES = 128 * 1024;
  private static final double MAX_PROBE_SELECTIVITY = 0.65;

  // Sorted page times make the overlap a contiguous range. Value chunks use the time
  // chunk's page ordinals (including empty pages), never their own sparse statistics.
  record Window(int first, int last, int count, int from, int length) {}

  Window window(TsFileSequenceReader reader, long start, long end, Window time) throws IOException {
    int size = header.getDataSize();
    if (size <= 0
        || (time != null && size / time.count < MIN_PAGE_BYTES)
        || header.getDataType().isBinary()
        || (header.getChunkType() & 0x3f) != MetaMarker.CHUNK_HEADER
        || (time == null && start <= metadata.getStartTime() && end >= metadata.getEndTime())) {
      return null;
    }
    final EncryptParameter encryptParam = reader.getEncryptParam();
    if (encryptParam != null && (encryptParam.isTdePageAead() || encryptParam.getKey() != null)) {
      // A page window starts at a non-zero page ordinal, while the direct readers start their
      // crypto page index at 0. Keep the whole chunk for encrypted files so page authentication
      // still uses the original page index.
      return null;
    }
    if (time == null && !isSelectiveEnough(metadata, start, end)) {
      return null;
    }
    long base = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    int first = -1, last = -1, from = 0, to = 0, ordinal = 0;
    boolean valueRangeComplete = time == null;
    for (int pos = 0; pos < size; ordinal++) {
      if (time != null && ordinal > time.last) {
        valueRangeComplete = true;
        break;
      }
      // Bounded probe; fall back for longer variable-size statistics or tiny pages.
      if (ordinal >= (time == null ? MAX_HEADER_PROBES : time.count)
          || (ordinal == 1
              && time == null
              && (header.getChunkType() & 0x80) == 0
              && pos < MIN_PAGE_BYTES)) {
        return null;
      }
      ByteBuffer probe = reader.readChunk(base + pos, Math.min(PROBE_BYTES, size - pos));
      int initial = probe.position();
      PageHeader page;
      try {
        page = PageHeader.deserializeFrom(probe, header.getDataType());
      } catch (BufferUnderflowException | IndexOutOfBoundsException e) {
        return null;
      }
      long next = (long) pos + probe.position() - initial + page.getCompressedSize();
      if (next <= pos || next > size || page.getCompressedSize() < 0) return null;
      if (time == null && (page.getStatistics() == null || page.getStartTime() > page.getEndTime()))
        return null;
      if (time == null && page.getStartTime() > end) {
        break;
      }
      if (time == null
          ? page.getStartTime() <= end && page.getEndTime() >= start
          : ordinal >= time.first && ordinal <= time.last) {
        if (first < 0) {
          first = ordinal;
          from = pos;
        }
        last = ordinal;
        to = (int) next;
      }
      pos = (int) next;
      if (time != null && ordinal == time.last) {
        valueRangeComplete = true;
        break;
      }
    }
    if (first < 0 || to - from == size || (time != null && !valueRangeComplete)) return null;
    return new Window(first, last, ordinal, from, to - from);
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

  static Window[] windows(
      TsFileSequenceReader reader, DirectQueryChunk[] chunks, long start, long end)
      throws IOException {
    if (chunks[0].header.getDataSize() <= 0
        || (start <= chunks[0].metadata.getStartTime() && end >= chunks[0].metadata.getEndTime())) {
      return null;
    }
    // Reject ineligible groups before probing even the shared time column.
    int columns = 0;
    for (DirectQueryChunk chunk : chunks) {
      if (chunk != null && chunk.header.getDataSize() > 0) {
        if (chunk.header.getDataType().isBinary()
            || (chunk.header.getChunkType() & 0x3f) != MetaMarker.CHUNK_HEADER
            || ++columns > MAX_HEADER_PROBES) {
          return null;
        }
      }
    }
    Window[] result = new Window[chunks.length];
    for (int i = 0; i < chunks.length; i++) {
      if (chunks[i] == null || chunks[i].header.getDataSize() == 0) {
        continue;
      }
      result[i] = chunks[i].window(reader, start, end, result[0]);
      if (result[i] == null || (i == 0 && result[0].count > MAX_HEADER_PROBES / columns)) {
        return null;
      }
    }
    return result;
  }

  Chunk readBody(final TsFileSequenceReader reader, Window window) throws IOException {
    long offset = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    ByteBuffer body =
        window == null
            ? reader.readChunk(offset, header.getDataSize())
            : reader.readChunk(offset + window.from, window.length);
    return new Chunk(
        header,
        body,
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }
}
