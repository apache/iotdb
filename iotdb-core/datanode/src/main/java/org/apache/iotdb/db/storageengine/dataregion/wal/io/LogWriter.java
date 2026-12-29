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

import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.Checkpoint;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.file.metadata.enums.CompressionType;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * LogWriter writes the binary logs into a file, including writing {@link WALEntry} into .wal file
 * and writing {@link Checkpoint} into .checkpoint file.
 */
public abstract class LogWriter implements ILogWriter {
  protected final File logFile;
  protected final FileChannel logChannel;
  // Only the sync thread updates the active WAL's size. A stale zero could make the consensus
  // iterator skip a forced roll on timeout, so it must see updates after the writer is published.
  protected volatile long originalSize = 0;
  protected WALFileContext fileContext;
  protected long blockIndex;
  protected long dataStartOffset;

  /**
   * 1 byte for whether enable compression, 4 byte for compressedSize, 4 byte for uncompressedSize
   */
  private final int COMPRESSED_HEADER_SIZE = Byte.BYTES + Integer.BYTES * 2;

  /** 1 byte for whether enable compression, 4 byte for uncompressedSize */
  private final int UN_COMPRESSED_HEADER_SIZE = Byte.BYTES + Integer.BYTES;

  private final ByteBuffer headerBuffer = ByteBuffer.allocate(COMPRESSED_HEADER_SIZE);
  private ICompressor compressor =
      ICompressor.getCompressor(
          IoTDBDescriptor.getInstance().getConfig().getWALCompressionAlgorithm());
  private ByteBuffer compressedByteBuffer;

  /** Minimum size to compress, use magic number 32 KB */
  private static long MIN_COMPRESSION_SIZE = 32 * 1024L;

  protected LogWriter(File logFile, WALFileVersion version) throws IOException {
    this.logFile = logFile;
    Path path = logFile.toPath();
    FileChannel channel;
    boolean created;
    while (true) {
      try {
        channel =
            FileChannel.open(
                path,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
        created = true;
        break;
      } catch (FileAlreadyExistsException e) {
        try {
          channel = FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
          created = false;
          break;
        } catch (NoSuchFileException missing) {
          // Preserve CREATE's behavior when a symlink points to a missing file. Resolve its
          // target so a failed initialization can remove that file and leave the link intact.
          if (Files.isSymbolicLink(path)) {
            path = path.resolveSibling(Files.readSymbolicLink(path));
          }
          // The existing file may also have been removed after the exclusive open failed.
        }
      }
    }
    this.logChannel = channel;
    try {
      if (version == WALFileVersion.EXTENDED) {
        fileContext = WALFormats.create(logFile, logChannel);
      } else if (logChannel.size() == 0
          && (version == WALFileVersion.V2 || version == WALFileVersion.V3)) {
        ByteBuffer magic = ByteBuffer.wrap(version.getVersionBytes());
        while (magic.hasRemaining()) {
          logChannel.write(magic);
        }
      }
      dataStartOffset = logChannel.position();
    } catch (IOException | RuntimeException | Error e) {
      // Release the channel and format resources before removing a failed successor.
      try {
        logChannel.close();
      } catch (IOException | RuntimeException | Error closeException) {
        if (e != closeException) {
          e.addSuppressed(closeException);
        }
      }
      if (fileContext != null) {
        try {
          fileContext.close();
        } catch (RuntimeException | Error closeException) {
          if (e != closeException) {
            e.addSuppressed(closeException);
          }
        }
      }
      if (created) {
        try {
          Files.deleteIfExists(path);
        } catch (IOException | RuntimeException | Error deleteException) {
          e.addSuppressed(deleteException);
        }
      }
      throw e;
    }
  }

  @Override
  public double write(ByteBuffer buffer, boolean allowCompress) throws IOException {
    long startTime = System.nanoTime();
    // To support hot loading, we can't define it as a variable,
    // because we need to dynamically check whether wal compression is enabled
    // each time the buffer is serialized
    CompressionType compressionType =
        allowCompress
            ? IoTDBDescriptor.getInstance().getConfig().getWALCompressionAlgorithm()
            : CompressionType.UNCOMPRESSED;
    int bufferSize = buffer.position();
    if (bufferSize == 0) {
      return 1.0;
    }
    originalSize += bufferSize;
    buffer.flip();
    boolean compressed = false;
    int uncompressedSize = bufferSize;
    if (compressionType != CompressionType.UNCOMPRESSED
        /* Do not compress buffer that is less than min size */
        && bufferSize > MIN_COMPRESSION_SIZE
        && compressedByteBuffer != null) {
      compressedByteBuffer.clear();
      if (compressor.getType() != compressionType) {
        compressor = ICompressor.getCompressor(compressionType);
      }
      compressor.compress(buffer, compressedByteBuffer);
      buffer = compressedByteBuffer;
      bufferSize = buffer.position();
      buffer.flip();
      compressed = true;
    }
    /*
     Header structure:
     [CompressionType(1 byte)][dataBufferSize(4 bytes)][uncompressedSize(4 bytes)]
    */
    headerBuffer.clear();
    headerBuffer.put(
        compressed ? compressionType.serialize() : CompressionType.UNCOMPRESSED.serialize());
    headerBuffer.putInt(bufferSize);
    if (compressed) {
      headerBuffer.putInt(uncompressedSize);
      WritingMetrics.getInstance().recordCompressWALBufferCost(System.nanoTime() - startTime);
    }
    startTime = System.nanoTime();
    if (fileContext != null) {
      int written =
          fileContext.writeData(
              logChannel,
              blockIndex,
              compressed ? compressionType : CompressionType.UNCOMPRESSED,
              uncompressedSize,
              buffer);
      blockIndex++;
      WritingMetrics.getInstance()
          .recordWroteWALBuffer(uncompressedSize, written, System.nanoTime() - startTime);
      return ((double) written / uncompressedSize);
    }
    headerBuffer.flip();
    while (headerBuffer.hasRemaining()) {
      logChannel.write(headerBuffer);
    }
    while (buffer.hasRemaining()) {
      logChannel.write(buffer);
    }
    WritingMetrics.getInstance()
        .recordWroteWALBuffer(uncompressedSize, bufferSize, System.nanoTime() - startTime);

    return ((double) bufferSize / uncompressedSize);
  }

  @Override
  public double write(ByteBuffer buffer) throws IOException {
    return write(buffer, true);
  }

  @Override
  public void force() throws IOException {
    force(true);
  }

  @Override
  public void force(boolean metaData) throws IOException {
    // A closed channel is a failed durability operation, not a successful no-op.
    logChannel.force(metaData);
  }

  @Override
  public long size() {
    return getLogFile().length();
  }

  public long originalSize() {
    return originalSize;
  }

  @Override
  public File getLogFile() {
    return logFile;
  }

  @Override
  public void close() throws IOException {
    if (logChannel != null) {
      try {
        if (logChannel.isOpen()) {
          logChannel.force(true);
        }
      } finally {
        try {
          logChannel.close();
        } finally {
          if (fileContext != null) {
            fileContext.close();
          }
        }
      }
    }
  }

  public void setCompressedByteBuffer(ByteBuffer compressedByteBuffer) {
    this.compressedByteBuffer = compressedByteBuffer;
  }

  public long getOffset() throws IOException {
    return logChannel.position();
  }
}
