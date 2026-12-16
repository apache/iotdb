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
import java.util.Arrays;

/** Keeps the authenticated header across reservation retries without retaining a chunk body. */
record DirectQueryChunk(ChunkMetadata metadata, ChunkHeader header) {
  private static final byte[] EMPTY_BYTES = new byte[0];

  DirectQueryChunk(final TsFileSequenceReader reader, final ChunkMetadata metadata)
      throws IOException {
    this(metadata, reader.readChunkHeader(metadata.getOffsetOfChunkHeader()));
  }

  private static final int MAX_HEADER_PROBES = 64;
  private static final int PROBE_BYTES = 128;
  private static final int MAX_PROBE_BYTES = 4096;
  private static final int MIN_CHUNK_BYTES = 512 * 1024;
  private static final int MIN_PAGE_BYTES = 128 * 1024;
  private static final double MAX_PROBE_SELECTIVITY = 0.65;

  // Sorted page times make the overlap a contiguous range. Value chunks use the time
  // chunk's page ordinals (including empty pages), never their own sparse statistics.
  record Window(int first, int last, int count, int from, int length) {
    static final Window EMPTY = new Window(-1, -1, 0, 0, 0);
    static final Window FULL = new Window(-1, -1, 0, 0, -1);

    boolean isEmpty() {
      return length == 0;
    }
  }

  int bodySize(final Window window) {
    return window == null || window == Window.FULL ? header.getDataSize() : window.length;
  }

  Window window(
      final TsFileSequenceReader reader, final long start, final long end, final Window time)
      throws IOException {
    final int size = header.getDataSize();
    if (size <= 0) {
      return Window.EMPTY;
    }
    if (time == Window.FULL || time == Window.EMPTY) {
      return time;
    }
    if (time == null
        && (start > end || end < metadata.getStartTime() || start > metadata.getEndTime())) {
      return Window.EMPTY;
    }
    if (size < MIN_CHUNK_BYTES
        || (time != null && (time.count <= 0 || size / time.count < MIN_PAGE_BYTES))
        || (header.getChunkType() & 0x3f) != MetaMarker.CHUNK_HEADER
        || (time == null && start <= metadata.getStartTime() && end >= metadata.getEndTime())) {
      return Window.FULL;
    }
    final EncryptParameter encryptParam = reader.getEncryptParam();
    if (encryptParam != null && (encryptParam.isTdePageAead() || encryptParam.getKey() != null)) {
      // A page window starts at a non-zero page ordinal, while the direct readers start their
      // crypto page index at 0. Keep the whole chunk for encrypted files so page authentication
      // still uses the original page index.
      return Window.FULL;
    }
    if (time == null && !isSelectiveEnough(metadata, start, end)) {
      return Window.FULL;
    }
    final long base = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    int first = -1;
    int last = -1;
    int from = 0;
    int to = 0;
    int ordinal = 0;

    for (int pos = 0; pos < size; ordinal++) {
      // Bounded probe; fall back for longer variable-size statistics or tiny pages.
      if (ordinal >= (time == null ? MAX_HEADER_PROBES : time.last + 1)
          || (ordinal == 1
              && time == null
              && (header.getChunkType() & 0x80) == 0
              && pos < MIN_PAGE_BYTES)) {
        return Window.FULL;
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
            return Window.FULL;
          }
          length = Math.min(length * 2, size - pos);
        }
      }
      final long next = (long) pos + headerBytes + page.getCompressedSize();
      if (next <= pos || next > size || page.getCompressedSize() < 0) {
        return Window.FULL;
      }
      if (time == null
          && (page.getStatistics() == null || page.getStartTime() > page.getEndTime())) {
        return Window.FULL;
      }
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
        ++ordinal;
        break;
      }
    }
    if (time != null && last != time.last) {
      return Window.FULL;
    }
    if (first < 0) {
      return Window.EMPTY;
    }
    if (to - from == size) {
      return Window.FULL;
    }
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
      final TsFileSequenceReader reader,
      final DirectQueryChunk[] chunks,
      final long start,
      final long end)
      throws IOException {
    // A gap in the time pages excludes all values, even binary or tiny columns that cannot
    // themselves be clipped. Otherwise either every column uses the same ordinals or none do.
    final Window[] result = new Window[chunks.length];
    result[0] = chunks[0].window(reader, start, end, null);
    if (result[0].isEmpty()) {
      Arrays.fill(result, Window.EMPTY);
      return result;
    }
    if (result[0] == Window.FULL) {
      return null;
    }
    int nonEmptyValueColumns = 0;
    for (int i = 1; i < chunks.length; i++) {
      if (chunks[i] != null && chunks[i].header.getDataSize() > 0) {
        nonEmptyValueColumns++;
      }
    }
    final long estimatedProbes =
        result[0].count + (long) nonEmptyValueColumns * (result[0].last + 1);
    if (estimatedProbes > MAX_HEADER_PROBES) {
      return null;
    }

    for (int i = 1; i < chunks.length; i++) {
      if (chunks[i] == null || chunks[i].header.getDataSize() == 0) {
        result[i] = Window.EMPTY;
        continue;
      }
      result[i] = chunks[i].window(reader, start, end, result[0]);
      if (result[i] == Window.FULL) {
        return null;
      }
    }
    return result;
  }

  Chunk readBody(final TsFileSequenceReader reader, final Window window) throws IOException {
    final int length = bodySize(window);
    final long offset = metadata.getOffsetOfChunkHeader() + header.getSerializedSize();
    final ByteBuffer body =
        length == 0
            ? ByteBuffer.wrap(EMPTY_BYTES)
            : reader.readChunk(offset + (window == null ? 0 : window.from), length);
    return new Chunk(
        header,
        body,
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }
}
