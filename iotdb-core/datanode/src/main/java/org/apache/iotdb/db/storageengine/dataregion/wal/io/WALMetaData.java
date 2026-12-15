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

package org.apache.iotdb.db.storageengine.dataregion.wal.io;

import org.apache.iotdb.commons.utils.IOUtils;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.exception.BrokenWALFileException;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALRepairWriter;
import org.apache.iotdb.db.utils.SerializedSize;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Metadata exists at the end of each wal file, including each entry's size, search index of first
 * entry and the number of entries.
 */
public class WALMetaData implements SerializedSize {

  private static final Logger logger = LoggerFactory.getLogger(WALMetaData.class);
  // search index 8 byte, wal entries' number 4 bytes
  private static final int FIXED_SERIALIZED_SIZE = Long.BYTES + Integer.BYTES;

  // search index of first entry
  private long firstSearchIndex;
  // each entry's size
  private final List<Integer> buffersSize;
  // memTable ids of this wal file
  private final Set<Long> memTablesId;
  private long truncateOffSet = 0;
  private boolean recoveredFromEntries;

  public WALMetaData() {
    this(ConsensusReqReader.DEFAULT_SEARCH_INDEX, new ArrayList<>(), new HashSet<>());
  }

  public WALMetaData(long firstSearchIndex, List<Integer> buffersSize, Set<Long> memTablesId) {
    this.firstSearchIndex = firstSearchIndex;
    this.buffersSize = buffersSize;
    this.memTablesId = memTablesId;
  }

  public void add(int size, long searchIndex, long memTableId) {
    if (buffersSize.isEmpty()) {
      firstSearchIndex = searchIndex;
    }
    buffersSize.add(size);
    memTablesId.add(memTableId);
  }

  public void addAll(WALMetaData metaData) {
    if (buffersSize.isEmpty()) {
      firstSearchIndex = metaData.getFirstSearchIndex();
    }
    buffersSize.addAll(metaData.getBuffersSize());
    memTablesId.addAll(metaData.getMemTablesId());
  }

  @Override
  public int serializedSize() {
    return FIXED_SERIALIZED_SIZE
        + buffersSize.size() * Integer.BYTES
        + (memTablesId.isEmpty() ? 0 : Integer.BYTES + memTablesId.size() * Long.BYTES);
  }

  public void serialize(ByteBuffer buffer) {
    buffer.putLong(firstSearchIndex);
    buffer.putInt(buffersSize.size());
    for (int size : buffersSize) {
      buffer.putInt(size);
    }
    if (!memTablesId.isEmpty()) {
      buffer.putInt(memTablesId.size());
      for (long memTableId : memTablesId) {
        buffer.putLong(memTableId);
      }
    }
  }

  public static WALMetaData deserialize(ByteBuffer buffer) {
    long firstSearchIndex = buffer.getLong();
    int entriesNum = buffer.getInt();
    // Reject corrupted counts before allocating arrays from an untrusted footer.
    if (entriesNum < 0 || entriesNum > buffer.remaining() / Integer.BYTES) {
      throw new IllegalArgumentException(
          StorageEngineMessages.EXCEPTION_UNEXPECTED_EXCEPTION_D66D276C);
    }
    List<Integer> buffersSize = new ArrayList<>(entriesNum);
    for (int i = 0; i < entriesNum; ++i) {
      int size = buffer.getInt();
      if (size <= 0) {
        throw new IllegalArgumentException(
            StorageEngineMessages.EXCEPTION_UNEXPECTED_EXCEPTION_D66D276C);
      }
      buffersSize.add(size);
    }
    Set<Long> memTablesId = new HashSet<>();
    if (buffer.hasRemaining()) {
      int memTablesIdNum = buffer.getInt();
      if (memTablesIdNum < 0 || memTablesIdNum > buffer.remaining() / Long.BYTES) {
        throw new IllegalArgumentException(
            StorageEngineMessages.EXCEPTION_UNEXPECTED_EXCEPTION_D66D276C);
      }
      for (int i = 0; i < memTablesIdNum; ++i) {
        memTablesId.add(buffer.getLong());
      }
    }
    return new WALMetaData(firstSearchIndex, buffersSize, memTablesId);
  }

  public List<Integer> getBuffersSize() {
    return buffersSize;
  }

  public Set<Long> getMemTablesId() {
    return memTablesId;
  }

  public long getFirstSearchIndex() {
    return firstSearchIndex;
  }

  public static WALMetaData readFromWALFile(File logFile, FileChannel channel) throws IOException {
    try {
      return readFromWALFileWithoutRecovery(logFile, channel);
    } catch (IOException metadataFailure) {
      logger.warn(
          StorageEngineMessages.LOG_FAIL_TO_READ_WAL_LOGS_FROM_ARG_SKIP_THEM_2B0565D7,
          logFile,
          metadataFailure);
      // Keep the original file when some entries are readable. The reconstructed metadata is an
      // in-memory view of that prefix; rewriting compressed segments while readers hold the file
      // open would invalidate their offsets.
      WALMetaData recovered = new WALMetaData();
      try (WALReader reader = new WALReader(logFile, true)) {
        long previousOffset = 0;
        while (reader.hasNext()) {
          WALEntry entry = reader.next();
          long offset = reader.getLogicalReadOffset();
          long searchIndex =
              entry.getType().needSearch() && entry.getValue() instanceof SearchNode searchNode
                  ? searchNode.getSearchIndex()
                  : ConsensusReqReader.DEFAULT_SEARCH_INDEX;
          // Use bytes consumed, since reserializing a legacy entry may change its encoded size.
          recovered.add(
              Math.toIntExact(offset - previousOffset), searchIndex, entry.getMemTableId());
          recovered.setTruncateOffSet(reader.getWALCurrentReadOffset());
          previousOffset = offset;
        }
        if (!recovered.getBuffersSize().isEmpty() || !reader.isFileCorrupted()) {
          recovered.recoveredFromEntries = true;
          return recovered;
        }
      }
      // Do not turn an unreadable nonempty file into an empty metadata result, which would let
      // WAL cleanup delete it. The suffix also excludes it from subsequent WAL enumeration.
      new WALRepairWriter(logFile).quarantine();
      throw metadataFailure;
    }
  }

  public boolean isRecoveredFromEntries() {
    return recoveredFromEntries;
  }

  /** Reads the footer only, so repair can validate it without recursively triggering recovery. */
  public static WALMetaData readFromWALFileWithoutRecovery(File logFile, FileChannel channel)
      throws IOException {
    if (WALFileVersion.isEmptyOrHeaderOnly(channel)) {
      return new WALMetaData();
    }
    WALFileVersion version = WALFileVersion.getVersion(channel);
    if (channel.size() < version.getVersionBytes().length + Integer.BYTES
        || !isValidMagicString(channel, version)) {
      throw new BrokenWALFileException(logFile);
    }

    // load metadata size
    WALMetaData metaData = null;
    long position;
    try {
      ByteBuffer metadataSizeBuf = ByteBuffer.allocate(Integer.BYTES);
      position = channel.size() - Integer.BYTES - (version.getVersionBytes().length);
      IOUtils.readFully(channel, metadataSizeBuf, position);
      metadataSizeBuf.flip();
      // load metadata
      int metadataSize = metadataSizeBuf.getInt();
      long dataStart = version == WALFileVersion.V1 ? 0 : version.getVersionBytes().length;
      if (metadataSize < FIXED_SERIALIZED_SIZE || metadataSize > position - dataStart) {
        throw new BrokenWALFileException(logFile);
      }
      ByteBuffer metadataBuf = ByteBuffer.allocate(metadataSize);
      IOUtils.readFully(channel, metadataBuf, position - metadataSize);
      metadataBuf.flip();
      metaData = WALMetaData.deserialize(metadataBuf);
      // versions before V1.3, should recover memTable ids from entries
      if (metaData.memTablesId.isEmpty()) {
        int offset = Byte.BYTES;
        for (int size : metaData.buffersSize) {
          channel.position(offset);
          ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
          IOUtils.readFully(channel, buffer);
          buffer.flip();
          metaData.memTablesId.add(buffer.getLong());
          offset += size;
        }
      }
    } catch (IllegalArgumentException e) {
      throw new BrokenWALFileException(logFile);
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException("Unexpected exception", e);
    }
    return metaData;
  }

  private static boolean isValidMagicString(FileChannel channel, WALFileVersion version)
      throws IOException {
    int magicLength = version.getVersionBytes().length;
    if (channel.size() < magicLength) {
      return false;
    }
    ByteBuffer magicStringBytes = ByteBuffer.allocate(magicLength);
    IOUtils.readFully(channel, magicStringBytes, channel.size() - magicLength);

    magicStringBytes.flip();
    String magicString = new String(magicStringBytes.array(), StandardCharsets.UTF_8);
    return version.getVersionString().equals(magicString);
  }

  public void setTruncateOffSet(long offset) {
    this.truncateOffSet = offset;
  }

  public long getTruncateOffSet() {
    return truncateOffSet;
  }
}
