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

import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PageIoTest {
  @Test
  public void testSinglePageMarkersAndTruncatedBodyEstimate() {
    final ChunkHeader header = mock(ChunkHeader.class);
    when(header.getChunkType()).thenReturn(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER);
    Assert.assertTrue(PageIo.isSinglePageChunk(header));
    when(header.getChunkType()).thenReturn(MetaMarker.VALUE_CHUNK_HEADER);
    Assert.assertFalse(PageIo.isSinglePageChunk(header));
    when(header.getChunkType()).thenReturn(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER);
    Assert.assertTrue(PageIo.isSinglePageChunk(header));
    final Chunk chunk = mock(Chunk.class);
    when(chunk.getHeader()).thenReturn(header);
    final ByteBuffer data = ByteBuffer.wrap(new byte[] {1, 5, 0});
    data.position(2);
    when(chunk.getData()).thenReturn(data);
    Assert.assertEquals(data.limit(), PageIo.estimatePageBytes(chunk, true));
    Assert.assertEquals(2, data.position());
  }

  @Test
  public void testUsesChunkTimeStatisticsBeforeScanningPages() throws Exception {
    final Chunk chunk = mock(Chunk.class);
    final ChunkHeader header = mock(ChunkHeader.class);
    when(chunk.getHeader()).thenReturn(header);
    when(header.getChunkType()).thenReturn(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER);
    final Statistics<?> statistics = mock(Statistics.class);
    when(statistics.getCount()).thenReturn(1);
    when(statistics.getStartTime()).thenReturn(0L);
    when(statistics.getEndTime()).thenReturn(10L);
    when(chunk.getChunkStatistic()).thenReturn(statistics);
    final ByteBuffer data = ByteBuffer.wrap(new byte[] {1, 2, 3});
    when(chunk.getData()).thenReturn(data);
    final int before = data.position();
    Assert.assertTrue(PageIo.hasPageInRange(chunk, 1, 2));
    Assert.assertFalse(PageIo.hasPageInRange(chunk, 20, 30));
    Assert.assertEquals(before, data.position());
  }

  @Test
  public void testScanSinglePageWithoutChunkStatistics() throws Exception {
    final Chunk chunk = mock(Chunk.class);
    final ChunkHeader header = mock(ChunkHeader.class);
    when(chunk.getHeader()).thenReturn(header);
    when(header.getChunkType()).thenReturn(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER);
    when(chunk.getData()).thenReturn(ByteBuffer.allocate(0));
    Assert.assertTrue(PageIo.hasPageInRange(chunk, 1, 2));
  }

  @Test
  public void testTruncatedMultiPageChunkIsNotPrunedOrConsumed() {
    final Chunk chunk = mock(Chunk.class);
    final ChunkHeader header = mock(ChunkHeader.class);
    when(chunk.getHeader()).thenReturn(header);
    when(header.getChunkType()).thenReturn(MetaMarker.TIME_CHUNK_HEADER);
    final ByteBuffer data = ByteBuffer.wrap(new byte[] {1});
    data.position(1);
    when(chunk.getData()).thenReturn(data);
    Assert.assertThrows(RuntimeException.class, () -> PageIo.hasPageInRange(chunk, 1, 2));
    Assert.assertEquals(1, data.position());
  }
}
