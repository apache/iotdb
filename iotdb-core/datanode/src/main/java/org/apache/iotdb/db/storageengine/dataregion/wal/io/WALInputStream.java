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

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.utils.IOUtils;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALBuffer;
import org.apache.iotdb.db.utils.MmapUtil;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.compress.IUnCompressor;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

public class WALInputStream extends InputStream implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(WALInputStream.class);
  private final FileChannel channel;

  /** 1 byte for whether enable compression, 4 byte for compressedSize */
  private final ByteBuffer segmentHeaderWithoutCompressedSizeBuffer =
      ByteBuffer.allocate(Integer.BYTES + Byte.BYTES);

  private final ByteBuffer compressedSizeBuffer = ByteBuffer.allocate(Integer.BYTES);
  private ByteBuffer dataBuffer = null;
  private ByteBuffer compressedBuffer = null;
  private long currentSegmentOffset = -1;
  private long currentSegmentBlockIndex;
  private long suspendedSegmentOffset = -1;
  private int suspendedSegmentPosition;
  private int suspendedSegmentRemaining;
  private final long fileSize;
  File logFile;
  /*
   The WAL file consist of following parts:
   [MagicString] [Segment 1] [Segment 2] ... [Segment N] [Metadata] [MagicString]
   The endOffset indicates the maximum offset that a segment can reach.
   Aka, the last byte of the last segment.
  */
  private long endOffset = -1;
  private long logicalReadOffset;
  private boolean recoveringEntries;
  private WALFileContext fileContext;
  private long dataStartOffset;
  private long blockIndex;

  WALFileVersion version;

  public WALInputStream(File logFile) throws IOException {
    this(logFile, false);
  }

  WALInputStream(File logFile, boolean ignoreMetadata) throws IOException {
    recoveringEntries = ignoreMetadata;
    channel = FileChannel.open(logFile.toPath());
    this.logFile = logFile;
    try {
      fileSize = channel.size();
      analyzeFileVersion();
      WALFormats.validateRead(logFile, version);
      if (version == WALFileVersion.EXTENDED) {
        fileContext = WALFormats.open(logFile, channel);
        dataStartOffset = channel.position();
        endOffset = fileSize;
      } else if (ignoreMetadata) {
        // Recovery must not trust even a plausible footer length. Stop at the entry end marker
        // or the first unreadable entry instead.
        endOffset = fileSize;
        channel.position(version == WALFileVersion.V1 ? 0 : version.getVersionBytes().length);
      } else {
        getEndOffset();
      }
    } catch (IOException | RuntimeException | Error e) {
      try {
        channel.close();
      } catch (IOException closeException) {
        e.addSuppressed(closeException);
      }
      if (fileContext != null) {
        try {
          fileContext.close();
        } catch (RuntimeException | Error closeException) {
          e.addSuppressed(closeException);
        }
      }
      if (version == WALFileVersion.EXTENDED && !WALFormatException.isFatal(e)) {
        throw new WALFormatException(
            StorageEngineMessages.EXCEPTION_UNSUPPORTED_OR_UNAVAILABLE_WAL_FORMAT_4629CFE4, e);
      }
      throw e;
    }
  }

  private void getEndOffset() throws IOException {
    try {
      if (WALFileVersion.isEmptyOrHeaderOnly(channel)
          || channel.size() < WALFileVersion.V2.getVersionBytes().length + Integer.BYTES) {
        // Empty and incomplete files have no metadata trailer, so there is no segment to read.
        endOffset = channel.size();
        return;
      }
      ByteBuffer metadataSizeBuf = ByteBuffer.allocate(Integer.BYTES);
      long position;
      if (version == WALFileVersion.V2 || version == WALFileVersion.V3) {
        // New Version
        ByteBuffer magicStringBuffer = ByteBuffer.allocate(version.getVersionBytes().length);
        IOUtils.readFully(
            channel, magicStringBuffer, channel.size() - version.getVersionBytes().length);
        magicStringBuffer.flip();
        if (logFile.getName().endsWith(IoTDBConstant.WAL_CHECKPOINT_FILE_SUFFIX)
            || !new String(magicStringBuffer.array(), StandardCharsets.UTF_8)
                .equals(version.getVersionString())) {
          // This is a broken wal or checkpoint file
          endOffset = channel.size();
          return;
        } else {
          // This is a normal wal file or check point file
          position = channel.size() - version.getVersionBytes().length - Integer.BYTES;
        }
      } else {
        if (logFile.getName().endsWith(IoTDBConstant.WAL_CHECKPOINT_FILE_SUFFIX)) {
          // this is an old check point file
          endOffset = channel.size();
          return;
        }
        // Old version
        ByteBuffer magicStringBuffer = ByteBuffer.allocate(version.getVersionBytes().length);
        IOUtils.readFully(
            channel, magicStringBuffer, channel.size() - version.getVersionBytes().length);
        magicStringBuffer.flip();
        if (!new String(magicStringBuffer.array(), StandardCharsets.UTF_8)
            .equals(version.getVersionString())) {
          // this is a broken wal file
          endOffset = channel.size();
          return;
        } else {
          position = channel.size() - version.getVersionBytes().length - Integer.BYTES;
        }
      }
      // Read the metadata size
      IOUtils.readFully(channel, metadataSizeBuf, position);
      metadataSizeBuf.flip();
      int metadataSize = metadataSizeBuf.getInt();
      long dataStart =
          version == WALFileVersion.V2 || version == WALFileVersion.V3
              ? version.getVersionBytes().length
              : 0;
      long dataEnd = position - metadataSize;
      if (metadataSize < 0 || dataEnd < dataStart || dataEnd > position) {
        // A damaged metadata length must not make the reader skip valid entries or seek before the
        // file header. Scan the remaining bytes so recovery can retain any readable prefix.
        endOffset = channel.size();
      } else {
        endOffset = dataEnd;
      }
    } finally {
      if (version == WALFileVersion.V2 || version == WALFileVersion.V3) {
        // Set the position back to the end of head magic string
        channel.position(version.getVersionBytes().length);
      } else {
        // There is no head magic string in V1 version
        channel.position(0);
      }
    }
  }

  private void analyzeFileVersion() throws IOException {
    version = WALFileVersion.getVersion(channel);
  }

  @Override
  public int read() throws IOException {
    if (Objects.isNull(dataBuffer) || dataBuffer.position() >= dataBuffer.limit()) {
      loadNextSegment();
    }
    int value = dataBuffer.get() & 0xFF;
    logicalReadOffset++;
    return value;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    if (Objects.isNull(dataBuffer) || dataBuffer.position() >= dataBuffer.limit()) {
      loadNextSegment();
    }
    if (dataBuffer.remaining() >= len) {
      dataBuffer.get(b, off, len);
      logicalReadOffset += len;
      return len;
    }
    int toBeRead = len;
    while (toBeRead > 0) {
      int remaining = dataBuffer.remaining();
      int bytesRead = Math.min(remaining, toBeRead);
      dataBuffer.get(b, off, bytesRead);
      logicalReadOffset += bytesRead;
      off += bytesRead;
      toBeRead -= bytesRead;
      if (toBeRead > 0) {
        loadNextSegment();
      }
    }
    return len;
  }

  @Override
  public void close() throws IOException {
    try {
      channel.close();
    } finally {
      try {
        releaseReadBuffers();
      } finally {
        try {
          if (fileContext != null) {
            fileContext.close();
          }
        } finally {
          suspendedSegmentOffset = -1;
          suspendedSegmentRemaining = 0;
        }
      }
    }
  }

  /**
   * Releases segment scratch buffers while preserving the unread position. A paused reader must not
   * pin a complete WAL segment for each subscription queue. The next read reloads only the current
   * segment, without reopening the file or rescanning entry metadata.
   */
  public void releaseReadBuffers() {
    if (dataBuffer != null && dataBuffer.hasRemaining()) {
      suspendedSegmentOffset = currentSegmentOffset;
      suspendedSegmentPosition = dataBuffer.position();
      suspendedSegmentRemaining = dataBuffer.remaining();
    }
    releaseSegment();
    MmapUtil.clean(compressedBuffer);
    dataBuffer = null;
    compressedBuffer = null;
  }

  /** Physical position in a sealed WAL. Extended formats also need the segment's block index. */
  record ReadPosition(
      long segmentOffset, int positionInSegment, long blockIndex, long logicalOffset) {}

  ReadPosition getReadPosition() throws IOException {
    if (suspendedSegmentOffset >= 0) {
      return new ReadPosition(
          suspendedSegmentOffset,
          suspendedSegmentPosition,
          currentSegmentBlockIndex,
          logicalReadOffset);
    }
    if (dataBuffer != null && dataBuffer.hasRemaining()) {
      return new ReadPosition(
          currentSegmentOffset, dataBuffer.position(), currentSegmentBlockIndex, logicalReadOffset);
    }
    // At a segment boundary the channel already points at the next header.
    return new ReadPosition(channel.position(), 0, blockIndex, logicalReadOffset);
  }

  void restoreReadPosition(ReadPosition position) throws IOException {
    releaseReadBuffers();
    suspendedSegmentOffset = -1;
    suspendedSegmentRemaining = 0;
    channel.position(position.segmentOffset());
    blockIndex = position.blockIndex();
    logicalReadOffset = position.logicalOffset();
    if (position.positionInSegment() > 0) {
      loadNextSegment();
      if (position.positionInSegment() >= dataBuffer.limit()) {
        throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
      }
      dataBuffer.position(position.positionInSegment());
    }
  }

  @Override
  public int available() throws IOException {
    long size = (endOffset - channel.position());
    if (!Objects.isNull(dataBuffer)) {
      size += dataBuffer.limit() - dataBuffer.position();
    } else {
      size += suspendedSegmentRemaining;
    }
    return (int) size;
  }

  private void loadNextSegment() throws IOException {
    if (suspendedSegmentOffset >= 0) {
      channel.position(suspendedSegmentOffset);
      if (version == WALFileVersion.EXTENDED) {
        blockIndex = currentSegmentBlockIndex;
      }
    }
    if (channel.position() >= endOffset) {
      throw new EOFException(StorageEngineMessages.REACH_END_OFFSET_OF_WAL_FILE);
    }
    long startTime = System.nanoTime();
    long startPosition = channel.position();
    if (version == WALFileVersion.EXTENDED) {
      loadNextExtendedSegment();
    } else if (version == WALFileVersion.V2 || version == WALFileVersion.V3) {
      loadNextSegmentV2();
    } else if (version == WALFileVersion.V1) {
      loadNextSegmentV1();
    } else {
      tryLoadSegment();
    }
    currentSegmentOffset = startPosition;
    if (suspendedSegmentOffset >= 0) {
      if (suspendedSegmentPosition >= dataBuffer.limit()) {
        throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
      }
      dataBuffer.position(suspendedSegmentPosition);
      suspendedSegmentOffset = -1;
      suspendedSegmentRemaining = 0;
    }
    WritingMetrics.getInstance()
        .recordWALRead(channel.position() - startPosition, System.nanoTime() - startTime);
  }

  private void loadNextExtendedSegment() throws IOException {
    releaseSegment();
    currentSegmentOffset = channel.position();
    currentSegmentBlockIndex = blockIndex;
    dataBuffer = fileContext.readSegment(channel, endOffset, blockIndex);
    if (dataBuffer == null || !dataBuffer.hasRemaining()) {
      throw WALFormatException.unsupported();
    }
    blockIndex++;
  }

  private void releaseSegment() {
    ByteBuffer segment = dataBuffer;
    dataBuffer = null;
    if (segment == null) {
      return;
    }
    if (fileContext != null) {
      fileContext.release(segment);
    } else {
      MmapUtil.clean(segment);
    }
  }

  private void loadNextSegmentV1() throws IOException {
    // just read raw data as input
    if (channel.position() >= fileSize) {
      throw new IOException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
    }
    if (Objects.isNull(dataBuffer)) {
      // read 128 KB
      dataBuffer = ByteBuffer.allocate(128 * 1024);
    }
    dataBuffer.clear();
    readWALBufferFromChannel(dataBuffer);
    dataBuffer.flip();
  }

  private void loadNextSegmentV2() throws IOException {
    long position = channel.position();
    SegmentInfo segmentInfo = getNextSegmentInfo();
    long remainingBytes = fileSize - channel.position();
    if (recoveringEntries && segmentInfo.compressionType == CompressionType.UNCOMPRESSED) {
      // Complete entries in a partially written uncompressed segment remain readable. A compressed
      // segment needs its full payload before any of its entries can be recovered.
      segmentInfo.dataInDiskSize = (int) Math.min(segmentInfo.dataInDiskSize, remainingBytes);
      segmentInfo.uncompressedSize = segmentInfo.dataInDiskSize;
    }
    if (segmentInfo.dataInDiskSize <= 0
        || segmentInfo.uncompressedSize <= 0
        || segmentInfo.dataInDiskSize > remainingBytes) {
      throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
    }
    // Recovery inspects untrusted headers. Bound allocations by the writer's configured segment
    // capacity so a tiny corrupt payload cannot request a huge decompression buffer.
    if (recoveringEntries
        && (segmentInfo.uncompressedSize > WALBuffer.ONE_THIRD_WAL_BUFFER_SIZE
            || (segmentInfo.compressionType != CompressionType.UNCOMPRESSED
                && segmentInfo.dataInDiskSize
                    > ICompressor.getCompressor(segmentInfo.compressionType)
                        .getMaxBytesForCompression(WALBuffer.ONE_THIRD_WAL_BUFFER_SIZE)))) {
      throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_FILE);
    }
    try {
      if (segmentInfo.compressionType != CompressionType.UNCOMPRESSED) {
        // A compressed segment
        if (Objects.isNull(dataBuffer)
            || dataBuffer.capacity() < segmentInfo.uncompressedSize
            || dataBuffer.capacity() > segmentInfo.uncompressedSize * 2) {
          MmapUtil.clean(dataBuffer);
          dataBuffer = ByteBuffer.allocateDirect(segmentInfo.uncompressedSize);
        }
        dataBuffer.clear();

        if (Objects.isNull(compressedBuffer)
            || compressedBuffer.capacity() < segmentInfo.dataInDiskSize
            || compressedBuffer.capacity() > segmentInfo.dataInDiskSize * 2) {
          MmapUtil.clean(compressedBuffer);
          compressedBuffer = ByteBuffer.allocateDirect(segmentInfo.dataInDiskSize);
        }
        compressedBuffer.clear();
        // limit the buffer to prevent it from reading too much byte than expected
        compressedBuffer.limit(segmentInfo.dataInDiskSize);
        readWALBufferFullyFromChannel(compressedBuffer);
        compressedBuffer.flip();
        IUnCompressor unCompressor = IUnCompressor.getUnCompressor(segmentInfo.compressionType);
        uncompressWALBuffer(compressedBuffer, dataBuffer, unCompressor);
      } else {
        // An uncompressed segment
        if (Objects.isNull(dataBuffer)
            || dataBuffer.capacity() < segmentInfo.dataInDiskSize
            || dataBuffer.capacity() > segmentInfo.dataInDiskSize * 2) {
          MmapUtil.clean(dataBuffer);
          dataBuffer = ByteBuffer.allocateDirect(segmentInfo.dataInDiskSize);
        }
        dataBuffer.clear();
        // limit the buffer to prevent it from reading too much byte than expected
        dataBuffer.limit(segmentInfo.dataInDiskSize);

        readWALBufferFullyFromChannel(dataBuffer);
      }
    } catch (Exception e) {
      logger.error(
          StorageEngineMessages.STORAGE_LOG_UNEXPECTED_ERROR_WHEN_LOADING_A_WAL_SEGMENT_IN_45B42CCF,
          segmentInfo,
          logFile,
          position,
          e);
      throw new IOException(e);
    }
    dataBuffer.flip();
  }

  private void tryLoadSegment() throws IOException {
    long originPosition = channel.position();
    try {
      loadNextSegmentV1();
      version = WALFileVersion.V1;
    } catch (Throwable e) {
      // failed to load in V2 way, try in V1 way
      channel.position(originPosition);
      loadNextSegmentV2();
      version = WALFileVersion.V2;
      logger.info(StorageEngineMessages.WAL_SEGMENT_V1_FAILED_V2_SUCCESS);
    }
  }

  /**
   * Since current WAL file is compressed, but some part of the system need to skip the offset of an
   * uncompressed wal file, this method is used to skip to the given logical position.
   *
   * @param pos The logical offset to skip to
   * @throws IOException If the file is broken or the given position is invalid
   */
  public void skipToGivenLogicalPosition(long pos) throws IOException {
    releaseReadBuffers();
    suspendedSegmentOffset = -1;
    suspendedSegmentRemaining = 0;
    if (version == WALFileVersion.EXTENDED) {
      if (pos < 0) {
        throw new WALFormatException(
            StorageEngineMessages.EXCEPTION_INVALID_WAL_LOGICAL_POSITION_8CF34AFE);
      }
      channel.position(dataStartOffset);
      blockIndex = 0;
      logicalReadOffset = 0;
      long remaining = pos;
      while (true) {
        loadNextExtendedSegment();
        if (remaining < dataBuffer.remaining()) {
          dataBuffer.position((int) remaining);
          logicalReadOffset = pos;
          return;
        }
        remaining -= dataBuffer.remaining();
      }
    }
    if (version == WALFileVersion.V2 || version == WALFileVersion.V3) {
      channel.position(version.getVersionBytes().length);
      long posRemain = pos;
      SegmentInfo segmentInfo;
      do {
        long currentPos = channel.position();
        segmentInfo = getNextSegmentInfo();
        if (posRemain >= segmentInfo.uncompressedSize) {
          posRemain -= segmentInfo.uncompressedSize;
          channel.position(currentPos + segmentInfo.dataInDiskSize + segmentInfo.headerSize());
        } else {
          currentSegmentOffset = currentPos;
          break;
        }
      } while (posRemain >= 0);

      if (segmentInfo.compressionType != CompressionType.UNCOMPRESSED) {
        compressedBuffer = ByteBuffer.allocateDirect(segmentInfo.dataInDiskSize);
        readWALBufferFullyFromChannel(compressedBuffer);
        compressedBuffer.flip();
        IUnCompressor unCompressor = IUnCompressor.getUnCompressor(segmentInfo.compressionType);
        dataBuffer = ByteBuffer.allocateDirect(segmentInfo.uncompressedSize);
        uncompressWALBuffer(compressedBuffer, dataBuffer, unCompressor);
        MmapUtil.clean(compressedBuffer);
        compressedBuffer = null;
      } else {
        dataBuffer = ByteBuffer.allocateDirect(segmentInfo.dataInDiskSize);
        readWALBufferFullyFromChannel(dataBuffer);
        dataBuffer.flip();
      }

      dataBuffer.position((int) posRemain);
    } else {
      dataBuffer = null;
      channel.position(pos);
    }
  }

  public void read(ByteBuffer buffer) throws IOException {
    int totalBytesToBeRead = buffer.remaining();
    while (totalBytesToBeRead > 0) {
      if (dataBuffer == null || dataBuffer.remaining() == 0) {
        loadNextSegment();
      }
      int currReadBytes = Math.min(dataBuffer.remaining(), totalBytesToBeRead);
      dataBuffer.get(buffer.array(), buffer.position(), currReadBytes);
      buffer.position(buffer.position() + currReadBytes);
      totalBytesToBeRead -= currReadBytes;
    }
    buffer.flip();
  }

  public long getFileCurrentPos() throws IOException {
    return channel.position();
  }

  public WALMetaData getWALMetaData() throws IOException {
    long position = channel.position();
    try {
      WALMetaData walMetaData = WALMetaData.readFromWALFile(logFile, channel);
      if (walMetaData.isRecoveredFromEntries()) {
        endOffset = fileSize;
        recoveringEntries = true;
      }
      return walMetaData;
    } finally {
      channel.position(position);
    }
  }

  public long getLogicalReadOffset() {
    return logicalReadOffset;
  }

  private SegmentInfo getNextSegmentInfo() throws IOException {
    segmentHeaderWithoutCompressedSizeBuffer.clear();
    readWALBufferFullyFromChannel(segmentHeaderWithoutCompressedSizeBuffer);
    segmentHeaderWithoutCompressedSizeBuffer.flip();
    SegmentInfo info = new SegmentInfo();
    info.compressionType =
        CompressionType.deserialize(segmentHeaderWithoutCompressedSizeBuffer.get());
    info.dataInDiskSize = segmentHeaderWithoutCompressedSizeBuffer.getInt();
    if (info.compressionType != CompressionType.UNCOMPRESSED) {
      compressedSizeBuffer.clear();
      readWALBufferFullyFromChannel(compressedSizeBuffer);
      compressedSizeBuffer.flip();
      info.uncompressedSize = compressedSizeBuffer.getInt();
    } else {
      info.uncompressedSize = info.dataInDiskSize;
    }
    return info;
  }

  private int readWALBufferFromChannel(ByteBuffer buffer) throws IOException {
    long startTime = System.nanoTime();
    int size = channel.read(buffer);
    WritingMetrics.getInstance().recordWALRead(size, System.nanoTime() - startTime);
    return size;
  }

  private void readWALBufferFullyFromChannel(ByteBuffer buffer) throws IOException {
    long startTime = System.nanoTime();
    int size = buffer.remaining();
    IOUtils.readFully(channel, buffer);
    WritingMetrics.getInstance().recordWALRead(size, System.nanoTime() - startTime);
  }

  private void uncompressWALBuffer(
      ByteBuffer compressed, ByteBuffer uncompressed, IUnCompressor unCompressor)
      throws IOException {
    long startTime = System.nanoTime();
    unCompressor.uncompress(compressed, uncompressed);
    WritingMetrics.getInstance().recordWALUncompressCost(System.nanoTime() - startTime);
  }

  private static class SegmentInfo {
    public CompressionType compressionType;
    public int dataInDiskSize;
    public int uncompressedSize;

    int headerSize() {
      return compressionType == CompressionType.UNCOMPRESSED
          ? Byte.BYTES + Integer.BYTES
          : Byte.BYTES + Integer.BYTES * 2;
    }

    @Override
    public String toString() {
      return "SegmentInfo{"
          + "compressionType="
          + compressionType
          + ", dataInDiskSize="
          + dataInDiskSize
          + ", uncompressedSize="
          + uncompressedSize
          + '}';
    }
  }
}
