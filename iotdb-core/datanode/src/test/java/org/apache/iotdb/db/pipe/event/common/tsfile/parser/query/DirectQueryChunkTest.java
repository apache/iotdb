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

import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DirectQueryChunkTest {
  private final TsFileSequenceReader reader = mock(TsFileSequenceReader.class);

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

    try (final Chunk body = chunk.readBody(reader)) {
      Assert.assertEquals(100, body.getData().remaining());
    }
    verify(metadataReader).readChunkHeader(0L);
    verify(reader, never()).readChunk(0L, 1 << 30);
    verify(reader).readChunk(10L, 100);
  }
}
