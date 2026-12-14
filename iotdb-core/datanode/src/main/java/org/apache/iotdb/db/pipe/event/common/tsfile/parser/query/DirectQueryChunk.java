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

import java.io.IOException;

/** Keeps the authenticated header across reservation retries without retaining a chunk body. */
record DirectQueryChunk(ChunkMetadata metadata, ChunkHeader header) {
  DirectQueryChunk(final TsFileSequenceReader reader, final ChunkMetadata metadata)
      throws IOException {
    this(metadata, reader.readChunkHeader(metadata.getOffsetOfChunkHeader()));
  }

  // Match TsFileSequenceReader.readMemChunk(ChunkMetadata), but reuse the header used for sizing.
  Chunk readBody(final TsFileSequenceReader reader) throws IOException {
    return new Chunk(
        header,
        reader.readChunk(
            metadata.getOffsetOfChunkHeader() + header.getSerializedSize(), header.getDataSize()),
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }
}
