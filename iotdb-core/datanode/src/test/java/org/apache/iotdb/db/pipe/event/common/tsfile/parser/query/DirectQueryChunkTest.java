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

import org.apache.iotdb.db.pipe.event.common.tsfile.parser.query.DirectQueryChunk.InvolvedPages;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.statistics.LongStatistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DirectQueryChunkTest {
  private static final int PAGE_BYTES = 256 * 1024;
  private final TsFileSequenceReader reader = mock(TsFileSequenceReader.class);

  @Test
  public void testGapReadsOnlyPageHeadersEvenWhenBodyRequested() throws IOException {
    final DirectQueryChunk time = chunk(2 * PAGE_BYTES);
    final DirectQueryChunk value = chunk(100);
    when(reader.readChunk(0L, 128)).thenReturn(page(0));
    when(reader.readChunk((long) PAGE_BYTES, 128)).thenReturn(page(100));

    final DirectQueryChunk[] chunks = {time, value};
    final InvolvedPages[] windows = DirectQueryChunk.windows(reader, chunks, 25, 75);
    for (int i = 0; i < chunks.length; ++i) {
      Assert.assertSame(InvolvedPages.EMPTY, windows[i]);
      Assert.assertEquals(0, chunks[i].bodySize(windows[i]));
      try (final Chunk body = chunks[i].readBody(reader, windows[i])) {
        Assert.assertEquals(0, body.getData().remaining());
      }
    }
    verify(reader).readChunk(0L, 128);
    verify(reader).readChunk((long) PAGE_BYTES, 128);
    verify(reader, times(2)).readChunk(anyLong(), anyInt());
  }

  @Test
  public void testEmptyAndMetadataMissRequireNoProbes() throws IOException {
    final DirectQueryChunk empty = chunk(0);
    Assert.assertSame(InvolvedPages.EMPTY, empty.window(reader, 0, 109, null));
    try (final Chunk body = empty.readBody(reader, null)) {
      Assert.assertEquals(0, body.getData().remaining());
    }
    final DirectQueryChunk small = chunk(100);
    Assert.assertSame(InvolvedPages.EMPTY, small.window(reader, 110, 120, null));
    Assert.assertSame(InvolvedPages.FULL, small.window(reader, 109, 120, null));
    Assert.assertEquals(100, small.bodySize(InvolvedPages.FULL));
    verify(reader, never()).readChunk(anyLong(), anyInt());
  }

  @Test
  public void testEmptyWindowBodyHasNoReaderIo() throws IOException {
    final DirectQueryChunk empty = chunk(2 * PAGE_BYTES);
    when(reader.readChunk(0L, 128)).thenReturn(page(0));
    when(reader.readChunk((long) PAGE_BYTES, 128)).thenReturn(page(100));
    final InvolvedPages window = empty.window(reader, 25, 75, null);
    Assert.assertSame(InvolvedPages.EMPTY, window);
    Assert.assertEquals(0, empty.bodySize(window));
    try (final Chunk body = empty.readBody(reader, window)) {
      Assert.assertEquals(0, body.getData().remaining());
    }
    verify(reader, times(2)).readChunk(anyLong(), anyInt());
    verify(reader, never()).readChunk(anyLong(), org.mockito.ArgumentMatchers.eq(2 * PAGE_BYTES));
  }

  @Test
  public void testProbeBudgetFallsBackBeforeReadingValueHeaders() throws IOException {
    final DirectQueryChunk time = chunk(8 * PAGE_BYTES, 0, 10_000);
    when(reader.readChunk(anyLong(), anyInt()))
        .thenAnswer(
            invocation -> {
              final long offset = invocation.getArgument(0);
              return page(offset / PAGE_BYTES * 100);
            });
    final DirectQueryChunk[] chunks = new DirectQueryChunk[9];
    chunks[0] = time;
    for (int i = 1; i < chunks.length; i++) {
      chunks[i] = chunk(8 * PAGE_BYTES, 0, 10_000);
    }

    Assert.assertNull(DirectQueryChunk.windows(reader, chunks, 0, 7 * 100));
    verify(reader, times(8)).readChunk(anyLong(), anyInt());
  }

  @Test
  public void testHighSelectivityWindowStillProbesPages() throws IOException {
    final DirectQueryChunk chunk = chunk(3 * PAGE_BYTES, 0, 209);
    when(reader.readChunk(0L, 128)).thenReturn(page(0));
    when(reader.readChunk((long) PAGE_BYTES, 128)).thenReturn(page(100));
    when(reader.readChunk((long) 2 * PAGE_BYTES, 128)).thenReturn(page(200));

    final InvolvedPages window = chunk.window(reader, 30, 205, null);
    Assert.assertNotSame(InvolvedPages.FULL, window);
    Assert.assertEquals(1, window.firstPage());
    Assert.assertEquals(2, window.lastPage());
    verify(reader, times(3)).readChunk(anyLong(), anyInt());
  }

  @Test
  public void testAlignedFallbackWhenValueCannotBeClipped() throws IOException {
    final DirectQueryChunk time = chunk(2 * PAGE_BYTES);
    when(reader.readChunk(0L, 128)).thenReturn(page(0));
    when(reader.readChunk((long) PAGE_BYTES, 128)).thenReturn(page(100));
    Assert.assertNull(
        DirectQueryChunk.windows(reader, new DirectQueryChunk[] {time, chunk(100)}, 100, 100));
  }

  @Test
  public void testSequentialReadRejectsLargeMetadataGapAfterHeaderProbe() throws IOException {
    final ChunkMetadata metadata = mock(ChunkMetadata.class);
    when(metadata.getOffsetOfChunkHeader()).thenReturn(0L);
    final ChunkHeader header = mock(ChunkHeader.class);
    when(header.getSerializedSize()).thenReturn(10);
    when(header.getDataSize()).thenReturn(100);
    final TsFileSequenceReader metadataReader = mock(TsFileSequenceReader.class);
    when(metadataReader.readChunkHeader(0L)).thenReturn(header);
    when(reader.readChunkHeader(0L)).thenReturn(header);
    when(reader.readChunk(10L, 100)).thenReturn(ByteBuffer.wrap(new byte[100]));
    final DirectQueryChunk chunk =
        DirectQueryChunk.sequential(metadata, 1L << 30, false, metadataReader);

    try (final Chunk body = chunk.readBody(reader, null)) {
      Assert.assertEquals(100, body.getData().remaining());
    }
    verify(metadataReader).readChunkHeader(0L);
    verify(reader, never()).readChunk(0L, 1 << 30);
    verify(reader).readChunk(10L, 100);
  }

  @Test
  public void testEncryptedChunksNeverProbe() throws IOException {
    final EncryptParameter encryption = mock(EncryptParameter.class);
    when(reader.getEncryptParam()).thenReturn(encryption);
    when(encryption.isTdePageAead()).thenReturn(true);
    final DirectQueryChunk time = chunk(2 * PAGE_BYTES);
    Assert.assertSame(InvolvedPages.FULL, time.window(reader, 100, 100, null));
    verify(reader, never()).readChunk(anyLong(), anyInt());
  }

  private static DirectQueryChunk chunk(final int size) {
    return chunk(size, 0, 109);
  }

  private static DirectQueryChunk chunk(final int size, final long startTime, final long endTime) {
    final ChunkMetadata metadata = mock(ChunkMetadata.class);
    when(metadata.getStartTime()).thenReturn(startTime);
    when(metadata.getEndTime()).thenReturn(endTime);
    final ChunkHeader header = mock(ChunkHeader.class);
    when(header.getDataSize()).thenReturn(size);
    when(header.getDataType()).thenReturn(TSDataType.INT64);
    when(header.getChunkType()).thenReturn(MetaMarker.CHUNK_HEADER);
    return new DirectQueryChunk(metadata, header);
  }

  private static ByteBuffer page(final long start) throws IOException {
    final LongStatistics statistics = new LongStatistics();
    statistics.update(start, start);
    statistics.update(start + 9, start + 9);
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new PageHeader(PAGE_BYTES, PAGE_BYTES, statistics).serializeTo(bytes);
    final int payload = PAGE_BYTES - bytes.size();
    bytes.reset();
    new PageHeader(payload, payload, statistics).serializeTo(bytes);
    return ByteBuffer.wrap(bytes.toByteArray());
  }
}
