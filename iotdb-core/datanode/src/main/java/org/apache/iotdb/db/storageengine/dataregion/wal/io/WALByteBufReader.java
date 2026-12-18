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

import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;

/**
 * This reader returns {@link WALEntry} as {@link ByteBuffer}, the usage of WALByteBufReader is like
 * {@link Iterator}.
 */
public class WALByteBufReader implements Closeable {
  private static final int READ_CHUNK_SIZE = 1024 * 1024;

  private WALMetaData metaData;
  private WALInputStream walInputStream;
  private DataInputStream logStream;
  private Iterator<Integer> sizeIterator;
  // V3: track current entry index to provide per-entry progress metadata
  private int currentEntryIndex = -1;

  public WALByteBufReader(File logFile) throws IOException {
    WALInputStream walInputStream = new WALInputStream(logFile);
    try {
      this.walInputStream = walInputStream;
      this.logStream = new DataInputStream(walInputStream);
      this.metaData = walInputStream.getWALMetaData();
      this.sizeIterator = metaData.getBuffersSize().iterator();
    } catch (Exception e) {
      walInputStream.close();
      throw e;
    }
  }

  public WALByteBufReader(File logFile, WALMetaData metaDataSnapshot) throws IOException {
    // A snapshot supplies the entry boundary for active files and recovered prefixes, whose footer
    // may be absent or damaged.
    WALInputStream walInputStream = new WALInputStream(logFile, true);
    try {
      this.walInputStream = walInputStream;
      this.logStream = new DataInputStream(walInputStream);
      this.metaData = metaDataSnapshot == null ? new WALMetaData() : metaDataSnapshot;
      this.sizeIterator = this.metaData.getBuffersSize().iterator();
    } catch (Exception e) {
      walInputStream.close();
      throw e;
    }
  }

  /** Like {@link Iterator#hasNext()}. */
  public boolean hasNext() {
    return sizeIterator.hasNext();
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
    for (int offset = 0; offset < size; ) {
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
    currentEntryIndex = entryIndex - 1;
    return true;
  }

  /** The next entry and its physical position, without retaining the reader or its buffers. */
  public static final class ReadPosition {
    private final File file;
    private final int entryIndex;
    private final WALInputStream.ReadPosition streamPosition;

    private ReadPosition(File file, int entryIndex, WALInputStream.ReadPosition streamPosition) {
      this.file = file;
      this.entryIndex = entryIndex;
      this.streamPosition = streamPosition;
    }
  }

  /** Saves a batch boundary for reopening the same sealed WAL file. */
  public ReadPosition getReadPosition() throws IOException {
    return new ReadPosition(
        walInputStream.logFile, currentEntryIndex + 1, walInputStream.getReadPosition());
  }

  /** Restores the byte stream and the entry metadata together on a newly opened reader. */
  public void restoreReadPosition(ReadPosition position) throws IOException {
    if (!walInputStream.logFile.equals(position.file)
        || position.entryIndex > metaData.getBuffersSize().size()) {
      throw new IOException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
    }
    walInputStream.restoreReadPosition(position.streamPosition);
    sizeIterator = metaData.getBuffersSize().listIterator(position.entryIndex);
    // position.entryIndex points to the next entry. Since next() increments currentEntryIndex
    // before reading, start one index earlier to keep the metadata aligned with the entry.
    currentEntryIndex = position.entryIndex - 1;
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
