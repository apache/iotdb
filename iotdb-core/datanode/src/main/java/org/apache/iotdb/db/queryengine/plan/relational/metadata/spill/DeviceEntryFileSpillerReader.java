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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.spill;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.NoSuchElementException;

public final class DeviceEntryFileSpillerReader implements DeviceEntryReader {

  private static final Logger LOGGER = LoggerFactory.getLogger(DeviceEntryFileSpillerReader.class);

  private final DeviceEntrySpillManager spillManager;
  private final String queryId;
  private final Path ownerDirectory;
  private final List<Path> segments;
  private final boolean deleteSegmentAfterRead;
  private final DeviceEntryIOContext ioContext;
  private final boolean duringFetchSchema;
  private int segmentIndex;
  private InputStream fileInput;
  private DataInputStream input;
  private Path currentSegment;
  private DeviceEntry next;

  public DeviceEntryFileSpillerReader(
      DeviceEntrySpillManager spillManager,
      String queryId,
      Path ownerDirectory,
      List<Path> segments,
      boolean deleteSegmentAfterRead,
      DeviceEntryIOContext ioContext,
      boolean duringFetchSchema) {
    this.spillManager = spillManager;
    this.queryId = queryId;
    this.ownerDirectory = ownerDirectory;
    this.segments = segments;
    this.deleteSegmentAfterRead = deleteSegmentAfterRead;
    this.ioContext = ioContext;
    this.duringFetchSchema = duringFetchSchema;
  }

  @Override
  public boolean hasNext() throws IOException {
    return spillManager.hasNextReader(this);
  }

  synchronized boolean hasNextInternal() throws IOException {
    if (next != null) {
      return true;
    }
    while (true) {
      if (input == null && !openNextSegment()) {
        return false;
      }
      checkTimeout();
      long startNanos = System.nanoTime();
      Integer length = readRecordLength();
      if (length == null) {
        closeCurrentSegment(true);
        continue;
      }
      byte[] bytes = new byte[length];
      input.readFully(bytes);
      if (ioContext != null) {
        if (duringFetchSchema) {
          ioContext.recordDiskIODuringFetchSchema(Integer.BYTES + length, startNanos);
        } else {
          ioContext.recordDiskIODuringDistributionPlan(Integer.BYTES + length, startNanos);
        }
      }
      next = DeviceEntry.deserialize(bytes);
      return true;
    }
  }

  private void checkTimeout() {
    if (ioContext != null) {
      ioContext.checkTimeout();
    }
  }

  @Override
  public DeviceEntry next() throws IOException {
    return spillManager.nextReader(this);
  }

  synchronized DeviceEntry nextInternal() throws IOException {
    if (!hasNextInternal()) {
      throw new NoSuchElementException(
          DataNodeQueryMessages.EXCEPTION_NO_MORE_DEVICEENTRY_RECORDS_ARE_AVAILABLE_8D51C199);
    }
    DeviceEntry result = next;
    next = null;
    return result;
  }

  String queryId() {
    return queryId;
  }

  Path ownerDirectory() {
    return ownerDirectory;
  }

  private boolean openNextSegment() throws IOException {
    if (segmentIndex >= segments.size()) {
      return false;
    }
    currentSegment = segments.get(segmentIndex++);
    fileInput = Files.newInputStream(currentSegment);
    input = new DataInputStream(new BufferedInputStream(fileInput));
    return true;
  }

  private void closeCurrentSegment(boolean fullyConsumed) throws IOException {
    try {
      input.close();
    } catch (IOException closeFailure) {
      try {
        fileInput.close();
      } catch (IOException fileCloseFailure) {
        if (closeFailure != fileCloseFailure) {
          closeFailure.addSuppressed(fileCloseFailure);
        }
      }
      throw closeFailure;
    }
    input = null;
    fileInput = null;
    if (fullyConsumed && deleteSegmentAfterRead) {
      try {
        Files.deleteIfExists(currentSegment);
      } catch (NoSuchFileException | AccessDeniedException e) {
        LOGGER.warn(
            String.format(
                DataNodeQueryMessages
                    .LOG_FAILED_TO_CLEAN_DEVICEENTRY_SPILL_DIRECTORY_FOR_QUERY_ARG_53D9C1FC,
                currentSegment));
      }
    }
    currentSegment = null;
  }

  private Integer readRecordLength() throws IOException {
    int firstByte = input.read();
    if (firstByte < 0) {
      return null;
    }
    int length =
        (firstByte << 24)
            | (input.readUnsignedByte() << 16)
            | (input.readUnsignedByte() << 8)
            | input.readUnsignedByte();
    if (length < 0 || length > input.available()) {
      throw new IOException(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_INVALID_DEVICEENTRY_RECORD_LENGTH_ARG_REMAINING_BYTES_ARG_F1C43B72,
              length,
              input.available()));
    }
    return length;
  }

  @Override
  public void close() throws IOException {
    spillManager.closeReader(this);
  }

  synchronized void closeInternal() throws IOException {
    if (input != null) {
      closeCurrentSegment(false);
    }
  }
}
