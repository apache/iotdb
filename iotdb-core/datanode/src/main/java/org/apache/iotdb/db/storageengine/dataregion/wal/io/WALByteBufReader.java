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

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryType;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALInfoEntry;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.OptionalLong;

/**
 * This reader returns {@link WALEntry} as {@link ByteBuffer}, the usage of WALByteBufReader is like
 * {@link Iterator}.
 */
public class WALByteBufReader implements Closeable {
  private static final int READ_CHUNK_SIZE = 1024 * 1024;
  // WALInfoEntry stores the encoded index after the entry header and plan node type.
  public static final int SEARCH_INDEX_OFFSET =
      WALInfoEntry.FIXED_SERIALIZED_SIZE + PlanNodeType.BYTES;

  private final WALMetaData metaData;
  private final WALInputStream walInputStream;
  private final DataInputStream logStream;
  private Iterator<Integer> sizeIterator;
  // V3: track current entry index to provide per-entry progress metadata
  private int currentEntryIndex = -1;
  private ReadPosition headerPosition;
  private ByteBuffer entryHeader;

  public WALByteBufReader(File logFile) throws IOException {
    this(new WALInputStream(logFile), null, null);
  }

  public WALByteBufReader(File logFile, WALMetaData metaDataSnapshot) throws IOException {
    // A snapshot supplies the entry boundary for active files and recovered prefixes, whose footer
    // may be absent or damaged.
    this(
        new WALInputStream(logFile, true),
        metaDataSnapshot == null ? new WALMetaData() : metaDataSnapshot,
        null);
  }

  private WALByteBufReader(WALInputStream input, WALMetaData snapshot, ReadPosition position)
      throws IOException {
    walInputStream = input;
    try {
      logStream = new DataInputStream(input);
      metaData = snapshot == null ? input.getWALMetaData() : snapshot;
      if (position == null) {
        sizeIterator = metaData.getBuffersSize().iterator();
      } else {
        input.restoreReadPosition(position.streamPosition);
        sizeIterator = metaData.getBuffersSize().listIterator(position.entryIndex);
        // position.entryIndex points to the next entry. Since next() increments currentEntryIndex
        // before reading, start one index earlier to keep the metadata aligned with the entry.
        currentEntryIndex = position.entryIndex - 1;
      }
    } catch (Exception e) {
      input.close();
      throw e;
    }
  }

  /** Like {@link Iterator#hasNext()}. */
  public boolean hasNext() {
    return sizeIterator.hasNext();
  }

  /**
   * Read only the next entry's header, keeping the cursor at its start. If this entry belongs to
   * the current group, next() reuses the prefix without reloading its compressed segment.
   */
  public long peekNextSearchIndex() throws IOException {
    if (headerPosition == null) {
      if (entryHeader == null) {
        entryHeader = ByteBuffer.allocate(SEARCH_INDEX_OFFSET + Long.BYTES);
      }
      headerPosition = getReadPosition();
      // Non-searchable entries may be shorter than the search index header.
      entryHeader.limit(
          Math.min(entryHeader.capacity(), metaData.getBuffersSize().get(currentEntryIndex + 1)));
      logStream.readFully(entryHeader.array(), 0, entryHeader.limit());
    }
    return WALEntryType.valueOf(entryHeader.get(0)).needSearch()
        ? SearchNode.extractSearchIndex(entryHeader.getLong(SEARCH_INDEX_OFFSET))
        : SearchNode.NO_CONSENSUS_INDEX;
  }

  /**
   * Classifies the next entry using V3 footer metadata. Empty means older, foreign, or incomplete
   * metadata cannot safely classify the entry, so the caller must inspect its header. A present
   * negative value means this entry is known to be non-searchable or no entry remains.
   */
  public OptionalLong peekNextLocalSearchIndex(int localNodeId) {
    if (localNodeId < 0) {
      return OptionalLong.empty();
    }
    final int nextEntryIndex = currentEntryIndex + 1;
    if (nextEntryIndex >= metaData.getBuffersSize().size()) {
      return OptionalLong.of(ConsensusReqReader.DEFAULT_SEARCH_INDEX);
    }
    final List<Short> nodeIds = metaData.getNodeIds();
    final List<Long> localSeqs = metaData.getLocalSeqs();
    if (nextEntryIndex >= nodeIds.size() || nextEntryIndex >= localSeqs.size()) {
      return OptionalLong.empty();
    }
    final int nodeId = nodeIds.get(nextEntryIndex);
    final long localSeq = localSeqs.get(nextEntryIndex);
    if (nodeId == localNodeId && localSeq >= 0) {
      return OptionalLong.of(localSeq);
    }
    if (nodeId < 0 && localSeq < 0) {
      return OptionalLong.of(ConsensusReqReader.DEFAULT_SEARCH_INDEX);
    }
    // Foreign requests may share this consensus index. Unknown or incomplete metadata cannot
    // classify the entry, so the caller must inspect its header.
    return OptionalLong.empty();
  }

  /**
   * Like {@link Iterator#next()}.
   *
   * @throws IOException when failing to read from channel.
   */
  public ByteBuffer next() throws IOException {
    currentEntryIndex++;
    int size = sizeIterator.next();
    final int entrySizeLimit =
        IoTDBDescriptor.getInstance().getConfig().getWalEntrySizeLimitInByte();
    if (size > entrySizeLimit) {
      throw new IOException(
          String.format(
              StorageEngineMessages.OVER_SIZED_WAL_ENTRY,
              size,
              entrySizeLimit,
              walInputStream.logFile));
    }
    // TODO: Reuse this buffer
    ByteBuffer buffer = ByteBuffer.allocate(size);
    /*
     Notice, we don't need to flip the buffer after calling
     logStream.readFully, since this function does not change
     the position of the buffer.
    */
    int offset = 0;
    if (headerPosition != null) {
      offset = entryHeader.limit();
      System.arraycopy(entryHeader.array(), 0, buffer.array(), 0, offset);
      headerPosition = null;
    }
    while (offset < size) {
      final int chunkSize = Math.min(READ_CHUNK_SIZE, size - offset);
      logStream.readFully(buffer.array(), offset, chunkSize);
      offset += chunkSize;
    }
    return buffer;
  }

  public boolean skipToEntryIndex(int entryIndex) throws IOException {
    if (entryIndex < 0 || entryIndex > metaData.getBuffersSize().size()) {
      return false;
    }
    long logicalPosition = 0L;
    for (int i = 0; i < entryIndex; i++) {
      logicalPosition += metaData.getBuffersSize().get(i);
    }
    if (entryIndex < metaData.getBuffersSize().size()) {
      walInputStream.skipToGivenLogicalPosition(logicalPosition);
    }
    sizeIterator = metaData.getBuffersSize().listIterator(entryIndex);
    headerPosition = null;
    currentEntryIndex = entryIndex - 1;
    return true;
  }

  /** Retains the sealed file's metadata across batches, without keeping its channel or buffers. */
  public static final class ReadPosition {
    private final File file;
    private final WALMetaData metaData;
    private final int entryIndex;
    private final WALInputStream.ReadPosition streamPosition;

    private ReadPosition(
        File file,
        WALMetaData metaData,
        int entryIndex,
        WALInputStream.ReadPosition streamPosition) {
      this.file = file;
      this.metaData = metaData;
      this.entryIndex = entryIndex;
      this.streamPosition = streamPosition;
    }

    /** Reuse the parsed footer only for the file from which this position was saved. */
    public WALByteBufReader reopen() throws IOException {
      return new WALByteBufReader(
          new WALInputStream(file, metaData.isRecoveredFromEntries()), metaData, this);
    }
  }

  /** Saves a batch boundary for reopening the same sealed WAL file. */
  public ReadPosition getReadPosition() throws IOException {
    if (headerPosition != null) {
      return headerPosition;
    }
    return new ReadPosition(
        walInputStream.logFile, metaData, currentEntryIndex + 1, walInputStream.getReadPosition());
  }

  public WALMetaData getMetaData() {
    return metaData;
  }

  public void releaseReadBuffers() {
    walInputStream.releaseReadBuffers();
  }

  @Override
  public void close() throws IOException {
    logStream.close();
  }

  public long getFirstSearchIndex() {
    return metaData.getFirstSearchIndex();
  }

  public long getCurrentEntryPhysicalTime() {
    List<Long> physicalTimes = metaData.getPhysicalTimes();
    if (currentEntryIndex >= 0 && currentEntryIndex < physicalTimes.size()) {
      return physicalTimes.get(currentEntryIndex);
    }
    return 0L;
  }

  public int getCurrentEntryNodeId() {
    List<Short> nodeIds = metaData.getNodeIds();
    if (currentEntryIndex >= 0 && currentEntryIndex < nodeIds.size()) {
      return nodeIds.get(currentEntryIndex);
    }
    return -1;
  }

  public long getCurrentEntryLocalSeq() {
    List<Long> localSeqs = metaData.getLocalSeqs();
    if (currentEntryIndex >= 0 && currentEntryIndex < localSeqs.size()) {
      return localSeqs.get(currentEntryIndex);
    }
    return metaData.getFirstSearchIndex() + currentEntryIndex;
  }

  public long getCurrentEntrySearchIndex() {
    final long firstSearchIndex = metaData.getFirstSearchIndex();
    if (firstSearchIndex == ConsensusReqReader.DEFAULT_SEARCH_INDEX) {
      return ConsensusReqReader.DEFAULT_SEARCH_INDEX;
    }
    return firstSearchIndex + currentEntryIndex;
  }

  /** Returns the current entry index (0-based). */
  public int getCurrentEntryIndex() {
    return currentEntryIndex;
  }
}
