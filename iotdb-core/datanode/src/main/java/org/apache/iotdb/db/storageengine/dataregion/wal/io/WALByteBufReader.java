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

import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;

import static org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALBuffer.ONE_THIRD_WAL_BUFFER_SIZE;

/**
 * This reader returns {@link WALEntry} as {@link ByteBuffer}, the usage of WALByteBufReader is like
 * {@link Iterator}.
 */
public class WALByteBufReader implements Closeable {
  private final WALInputStream walInputStream;
  private WALMetaData metaData;
  private DataInputStream logStream;
  private Iterator<Integer> sizeIterator;

  public WALByteBufReader(File logFile) throws IOException {
    this(logFile, null);
  }

  public WALByteBufReader(File logFile, WALMetaData metaDataSnapshot) throws IOException {
    // The snapshot defines the entry boundaries when a recovered prefix has no valid footer.
    walInputStream = new WALInputStream(logFile, metaDataSnapshot != null);
    try {
      this.logStream = new DataInputStream(walInputStream);
      this.metaData = metaDataSnapshot == null ? walInputStream.getWALMetaData() : metaDataSnapshot;
      this.sizeIterator = metaData.getBuffersSize().iterator();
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
    int size = sizeIterator.next();
    if (size > ONE_THIRD_WAL_BUFFER_SIZE) {
      throw new IOException(
          String.format(
              StorageEngineMessages
                  .EXCEPTION_THE_WAL_ENTRY_SIZE_ARG_EXCEEDS_THE_LIMIT_ARG_WHICH_MAY_BE_A_RESULT_OF_FILE_CORRUPTION_OR_CONFIGURATION_CHANGE_PLEASE_INCREASE_WAL_BUFFER_SIZE_IN_BYTE_OR_QUARANTINE_THE_FILE_ARG_CE8B6A74,
              size,
              ONE_THIRD_WAL_BUFFER_SIZE,
              walInputStream.logFile));
    }
    // TODO: Reuse this buffer
    ByteBuffer buffer = ByteBuffer.allocate(size);
    /*
     Notice, we don't need to flip the buffer after calling
     logStream.readFully, since this function does not change
     the position of the buffer.
    */
    logStream.readFully(buffer.array(), 0, size);
    return buffer;
  }

  public WALMetaData getMetaData() {
    return metaData;
  }

  @Override
  public void close() throws IOException {
    logStream.close();
  }

  public long getFirstSearchIndex() {
    return metaData.getFirstSearchIndex();
  }
}
