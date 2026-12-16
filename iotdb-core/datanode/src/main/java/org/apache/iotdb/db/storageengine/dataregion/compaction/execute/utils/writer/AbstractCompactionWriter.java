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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.writer;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionLastTimeCheckFailedException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.FollowingBatchCompactionAlignedChunkWriter;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.fast.element.AlignedPageElement;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.fast.element.ChunkMetadataElement;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.writer.flushcontroller.AbstractCompactionFlushController;
import org.apache.iotdb.db.storageengine.dataregion.compaction.io.CompactionTsFileWriter;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.Schema;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.function.Function;

public abstract class AbstractCompactionWriter implements AutoCloseable {
  protected int subTaskNum = IoTDBDescriptor.getInstance().getConfig().getSubCompactionTaskNum();

  // check if there is unseq error point during writing
  protected long[] lastTime = new long[subTaskNum];
  protected boolean[] lastTimeSet = new boolean[subTaskNum];

  // Each sub task has its own chunk writer.
  // The index of the array corresponds to subTaskId.
  protected IChunkWriter[] chunkWriters = new IChunkWriter[subTaskNum];

  @SuppressWarnings("unchecked")
  private final Function<EncryptParameter, IChunkWriter>[] chunkWriterFactories =
      new Function[subTaskNum];

  private final EncryptParameter[] chunkWriterEncryptionParameters =
      new EncryptParameter[subTaskNum];

  // Each sub task has point count in current measurment, which is used to check size.
  // The index of the array corresponds to subTaskId.
  protected int[] chunkPointNumArray = new int[subTaskNum];

  // Each sub task has estimated total size of written points in current chunk.
  // The index of the array corresponds to subTaskId.
  protected long[] writtenPointTotalSizeArray = new long[subTaskNum];

  // Whether each sub task's current chunk writer contains TEXT, STRING, BLOB or OBJECT.
  protected boolean[] hasVariableLengthTypeArray = new boolean[subTaskNum];

  // used to control the target chunk size
  protected long targetChunkSize = IoTDBDescriptor.getInstance().getConfig().getTargetChunkSize();

  // used to control the point num of target chunk
  protected long targetChunkPointNum =
      IoTDBDescriptor.getInstance().getConfig().getTargetChunkPointNum();

  // When num of points writing into target files reaches check point, then check chunk size
  @SuppressWarnings("squid:S1170")
  private final long checkPoint = (targetChunkPointNum >= 10 ? targetChunkPointNum : 10) / 10;

  private final long[] lastCheckIndexArray = new long[subTaskNum];

  // When estimated size of written points reaches check point, then check chunk size.
  private final long writtenPointTotalSizeCheckPoint = Math.max(targetChunkSize / 10, 1L);

  private final long[] lastWrittenPointTotalSizeCheckIndexArray = new long[subTaskNum];

  // if unsealed chunk size is lower then this, then deserialize next chunk no matter it is
  // overlapped or not
  protected long chunkSizeLowerBoundInCompaction =
      IoTDBDescriptor.getInstance().getConfig().getChunkSizeLowerBoundInCompaction();

  // if point num of unsealed chunk is lower then this, then deserialize next chunk no matter it is
  // overlapped or not
  protected long chunkPointNumLowerBoundInCompaction =
      IoTDBDescriptor.getInstance().getConfig().getChunkPointNumLowerBoundInCompaction();

  // if unsealed page size is lower then this, then deserialize next page no matter it is
  // overlapped or not
  protected long pageSizeLowerBoundInCompaction = chunkSizeLowerBoundInCompaction / 10;

  // if point num of unsealed page is lower then this, then deserialize next page no matter it is
  // overlapped or not
  protected long pagePointNumLowerBoundInCompaction = chunkPointNumLowerBoundInCompaction / 10;

  protected boolean isAlign;

  protected IDeviceID deviceId;

  protected String[] measurementId = new String[subTaskNum];

  protected ModEntry ttlDeletionForCurrentDevice;

  private EncryptParameter encryptParameter;

  protected CompactionTaskSummary compactionTaskSummary;

  public abstract void startChunkGroup(IDeviceID deviceId, boolean isAlign) throws IOException;

  public abstract void endChunkGroup() throws IOException;

  public void setTTLDeletion(ModEntry ttlDeletion) {
    this.ttlDeletionForCurrentDevice = ttlDeletion;
  }

  public ModEntry getTTLLowerBoundForCurrentDevice() {
    return ttlDeletionForCurrentDevice;
  }

  public void startMeasurement(String measurement, IChunkWriter chunkWriter, int subTaskId) {
    chunkWriterFactories[subTaskId] = null;
    chunkWriterEncryptionParameters[subTaskId] = null;
    resetChunkWriterStatistics(subTaskId);
    lastTimeSet[subTaskId] = false;
    chunkWriters[subTaskId] = chunkWriter;
    measurementId[subTaskId] = measurement;
    hasVariableLengthTypeArray[subTaskId] = containsVariableLengthType(chunkWriter);
  }

  public void startMeasurement(
      String measurement,
      Function<EncryptParameter, IChunkWriter> chunkWriterFactory,
      int subTaskId) {
    // Preserve measurement initialization performed by specialized writers, including repair.
    EncryptParameter encryptParameter = getEncryptParameter();
    startMeasurement(measurement, chunkWriterFactory.apply(encryptParameter), subTaskId);
    chunkWriterFactories[subTaskId] = chunkWriterFactory;
    chunkWriterEncryptionParameters[subTaskId] = encryptParameter;
  }

  protected void switchChunkWriterEncryptionParameter(
      EncryptParameter encryptParameter, int subTaskId) {
    Function<EncryptParameter, IChunkWriter> chunkWriterFactory = chunkWriterFactories[subTaskId];
    if (chunkWriterFactory == null
        || (isUnencrypted(chunkWriterEncryptionParameters[subTaskId])
            && isUnencrypted(encryptParameter))) {
      return;
    }
    IChunkWriter chunkWriter = chunkWriterFactory.apply(encryptParameter);
    chunkWriters[subTaskId] = chunkWriter;
    hasVariableLengthTypeArray[subTaskId] = containsVariableLengthType(chunkWriter);
    chunkWriterEncryptionParameters[subTaskId] = encryptParameter;
  }

  protected void clearChunkWriterFactory(int subTaskId) {
    chunkWriterFactories[subTaskId] = null;
    chunkWriterEncryptionParameters[subTaskId] = null;
  }

  private static boolean isUnencrypted(EncryptParameter encryptParameter) {
    if (encryptParameter == null) {
      return true;
    }
    if (encryptParameter.isTdePageAead()) {
      return false;
    }
    String type = encryptParameter.getType();
    return "UNENCRYPTED".equals(type) || "org.apache.tsfile.encrypt.UNENCRYPTED".equals(type);
  }

  private boolean containsVariableLengthType(IChunkWriter chunkWriter) {
    if (chunkWriter instanceof ChunkWriterImpl) {
      return ((ChunkWriterImpl) chunkWriter).getDataType().isBinary();
    }
    AlignedChunkWriterImpl alignedChunkWriter = (AlignedChunkWriterImpl) chunkWriter;
    for (ValueChunkWriter valueChunkWriter : alignedChunkWriter.getValueChunkWriterList()) {
      if (valueChunkWriter.getDataType().isBinary()) {
        return true;
      }
    }
    return false;
  }

  public abstract void endMeasurement(int subTaskId) throws IOException;

  public abstract void write(TimeValuePair timeValuePair, int subTaskId) throws IOException;

  public abstract void write(TsBlock tsBlock, int subTaskId) throws IOException;

  public abstract void endFile() throws IOException;

  public abstract long getWriterSize() throws IOException;

  /**
   * Update startTime and endTime of the current device in each target resources, and check whether
   * to flush chunk metadatas or not.
   *
   * @throws IOException if io errors occurred
   */
  public abstract void checkAndMayFlushChunkMetadata() throws IOException;

  protected void writeDataPoint(
      long timestamp, TsPrimitiveType value, IChunkWriter chunkWriter, int subTaskId) {
    if (chunkWriter instanceof ChunkWriterImpl) {
      ChunkWriterImpl chunkWriterImpl = (ChunkWriterImpl) chunkWriter;
      Type.fromTsDataType(chunkWriterImpl.getDataType()).write(chunkWriterImpl, timestamp, value);
      if (hasVariableLengthTypeArray[subTaskId]) {
        writtenPointTotalSizeArray[subTaskId] += Long.BYTES + estimateWrittenValueSize(value);
      }
    } else {
      AlignedChunkWriterImpl alignedChunkWriter = (AlignedChunkWriterImpl) chunkWriter;
      alignedChunkWriter.write(timestamp, value.getVector());
      if (hasVariableLengthTypeArray[subTaskId]) {
        writtenPointTotalSizeArray[subTaskId] += estimateWrittenPointTotalSize(value);
      }
    }
    chunkPointNumArray[subTaskId]++;
  }

  private long estimateWrittenPointTotalSize(TsPrimitiveType value) {
    long size = Long.BYTES;
    TsPrimitiveType[] vector = value.getVector();
    for (TsPrimitiveType tsPrimitiveType : vector) {
      if (tsPrimitiveType == null) {
        continue;
      }
      size += estimateWrittenValueSize(tsPrimitiveType);
    }
    return size;
  }

  protected long estimateWrittenPointTotalSize(TsBlock tsBlock) {
    int pointCount = tsBlock.getPositionCount();
    long size = (long) Long.BYTES * pointCount;
    Column[] columns = tsBlock.getValueColumns();
    for (Column column : columns) {
      TSDataType dataType = column.getDataType();
      Type type = Type.fromTsDataType(dataType);
      if (dataType.isBinary()) {
        for (int j = 0; j < pointCount; j++) {
          if (column.isNull(j)) {
            continue;
          }
          // The checkpoint estimate historically excludes the binary length prefix.
          size += type.calcTypeSize(type.getObject(column, j)) - Integer.BYTES;
        }
        continue;
      }
      // This is only used as a checkpoint estimate, so fixed-width values use count directly.
      size += type.estimateValueSize() * pointCount;
    }
    return size;
  }

  private long estimateWrittenValueSize(TsPrimitiveType value) {
    int valueSize = Type.fromTsDataType(value.getDataType()).calcTypeSize(value);
    // The checkpoint estimate historically excludes the binary length prefix.
    return value.getDataType().isBinary() ? valueSize - Integer.BYTES : valueSize;
  }

  @SuppressWarnings("squid:S2445")
  protected void sealChunk(
      CompactionTsFileWriter targetWriter, IChunkWriter chunkWriter, int subTaskId)
      throws IOException {
    synchronized (targetWriter) {
      targetWriter.writeChunk(chunkWriter);
    }
    resetChunkWriterStatistics(subTaskId);
  }

  private void resetChunkWriterStatistics(int subTaskId) {
    chunkPointNumArray[subTaskId] = 0;
    writtenPointTotalSizeArray[subTaskId] = 0;
    lastCheckIndexArray[subTaskId] = 0;
    lastWrittenPointTotalSizeCheckIndexArray[subTaskId] = 0;
  }

  public abstract EncryptParameter getEncryptParameter();

  public abstract boolean flushNonAlignedChunk(
      Chunk chunk, ChunkMetadata chunkMetadata, int subTaskId) throws IOException;

  public abstract boolean flushAlignedChunk(
      ChunkMetadataElement chunkMetadataElement, int subTaskId) throws IOException;

  public abstract boolean flushBatchedValueChunk(
      ChunkMetadataElement chunkMetadataElement,
      int subTaskId,
      AbstractCompactionFlushController flushController)
      throws IOException;

  @SuppressWarnings("squid:S2445")
  protected void flushNonAlignedChunkToFileWriter(
      CompactionTsFileWriter targetWriter, Chunk chunk, ChunkMetadata chunkMetadata, int subTaskId)
      throws IOException {
    synchronized (targetWriter) {
      // seal last chunk to file writer
      targetWriter.writeChunk(chunkWriters[subTaskId]);
      resetChunkWriterStatistics(subTaskId);
      targetWriter.writeChunk(chunk, chunkMetadata);
    }
  }

  @SuppressWarnings("squid:S2445")
  protected void flushAlignedChunkToFileWriter(
      CompactionTsFileWriter targetWriter,
      Chunk timeChunk,
      IChunkMetadata timeChunkMetadata,
      List<Chunk> valueChunks,
      List<IChunkMetadata> valueChunkMetadatas,
      int subTaskId)
      throws IOException {
    synchronized (targetWriter) {
      AlignedChunkWriterImpl alignedChunkWriter = (AlignedChunkWriterImpl) chunkWriters[subTaskId];
      // seal last chunk to file writer
      targetWriter.writeChunk(alignedChunkWriter);
      resetChunkWriterStatistics(subTaskId);

      targetWriter.markStartingWritingAligned();

      // flush time chunk
      if (timeChunk != null) {
        // time chunk may be null when compact following series batch
        targetWriter.writeChunk(timeChunk, (ChunkMetadata) timeChunkMetadata);
      }

      // flush value chunks
      for (int i = 0; i < valueChunks.size(); i++) {
        Chunk valueChunk = valueChunks.get(i);
        if (valueChunk == null) {
          // sub sensor does not exist in current file or value chunk has been deleted completely
          ValueChunkWriter valueChunkWriter = alignedChunkWriter.getValueChunkWriterByIndex(i);
          targetWriter.writeEmptyValueChunk(
              valueChunkWriter.getMeasurementId(),
              valueChunkWriter.getCompressionType(),
              valueChunkWriter.getDataType(),
              valueChunkWriter.getEncodingType(),
              Statistics.getStatsByType(valueChunkWriter.getDataType()));
          continue;
        }
        targetWriter.writeChunk(valueChunk, (ChunkMetadata) valueChunkMetadatas.get(i));
      }

      targetWriter.markEndingWritingAligned();
    }
  }

  public abstract boolean flushNonAlignedPage(
      ByteBuffer compressedPageData, PageHeader pageHeader, int subTaskId)
      throws IOException, PageException;

  protected void flushNonAlignedPageToChunkWriter(
      ChunkWriterImpl chunkWriter,
      ByteBuffer compressedPageData,
      PageHeader pageHeader,
      int subTaskId)
      throws PageException {
    // seal current page
    chunkWriter.sealCurrentPage();
    // flush the plaintext page through the target writer so page-AEAD encryption can be applied
    chunkWriter.writePlaintextPageHeaderAndDataIntoBuff(compressedPageData, pageHeader);

    chunkPointNumArray[subTaskId] += pageHeader.getStatistics().getCount();
    if (hasVariableLengthTypeArray[subTaskId]) {
      writtenPointTotalSizeArray[subTaskId] += pageHeader.getSerializedPageSize();
    }
  }

  public abstract boolean flushAlignedPage(AlignedPageElement alignedPageElement, int subTaskId)
      throws IOException, PageException;

  public abstract boolean flushBatchedValuePage(
      AlignedPageElement alignedPageElement,
      int subTaskId,
      AbstractCompactionFlushController flushController)
      throws PageException, IOException;

  protected void flushAlignedPageToChunkWriter(
      AlignedChunkWriterImpl alignedChunkWriter,
      AlignedPageElement alignedPageElement,
      int subTaskId)
      throws IOException, PageException {
    PageHeader timePageHeader = alignedPageElement.getTimePageHeader();
    List<PageHeader> valuePageHeaders = alignedPageElement.getValuePageHeaders();
    List<ByteBuffer> compressedValuePageDatas = alignedPageElement.getValuePageDataList();
    // seal current page
    alignedChunkWriter.sealCurrentPage();
    // flush the plaintext time page through the target writer for page-AEAD encryption
    alignedChunkWriter.writePlaintextPageHeaderAndDataIntoTimeBuff(
        alignedPageElement.getTimePageData(), timePageHeader);

    long writtenValuePageSize = 0;
    // flush new value pages to chunk writer directly
    for (int i = 0; i < valuePageHeaders.size(); i++) {
      PageHeader valuePageHeader = valuePageHeaders.get(i);
      if (valuePageHeader == null) {
        // sub sensor does not exist in current file or value page has been deleted completely;
        // write an empty page, which is excluded from the size accounting below
        alignedChunkWriter.getValueChunkWriterByIndex(i).writeEmptyPageToPageBuffer();
        continue;
      }
      alignedChunkWriter.writePlaintextPageHeaderAndDataIntoValueBuff(
          compressedValuePageDatas.get(i), valuePageHeader, i);
      if (hasVariableLengthTypeArray[subTaskId]) {
        writtenValuePageSize += valuePageHeader.getSerializedPageSize();
      }
    }

    chunkPointNumArray[subTaskId] += timePageHeader.getStatistics().getCount();
    if (hasVariableLengthTypeArray[subTaskId]) {
      // Direct-flushed pages are already serialized, so use page size as checkpoint estimate.
      writtenPointTotalSizeArray[subTaskId] +=
          timePageHeader.getSerializedPageSize() + writtenValuePageSize;
    }
  }

  protected void checkChunkSizeAndMayOpenANewChunk(
      CompactionTsFileWriter fileWriter, IChunkWriter chunkWriter, int subTaskId)
      throws IOException {
    if (chunkWriter instanceof FollowingBatchCompactionAlignedChunkWriter
        && chunkWriter.checkIsChunkSizeOverThreshold(targetChunkSize, targetChunkPointNum, false)) {
      sealChunk(fileWriter, chunkWriter, subTaskId);
      return;
    }
    boolean reachesPointCheckPoint =
        chunkPointNumArray[subTaskId] >= (lastCheckIndexArray[subTaskId] + 1) * checkPoint;
    boolean reachesSizeCheckPoint =
        hasVariableLengthTypeArray[subTaskId]
            && writtenPointTotalSizeArray[subTaskId]
                >= (lastWrittenPointTotalSizeCheckIndexArray[subTaskId] + 1)
                    * writtenPointTotalSizeCheckPoint;
    if (reachesPointCheckPoint || reachesSizeCheckPoint) {
      lastCheckIndexArray[subTaskId] = chunkPointNumArray[subTaskId] / checkPoint;
      lastWrittenPointTotalSizeCheckIndexArray[subTaskId] =
          writtenPointTotalSizeArray[subTaskId] / writtenPointTotalSizeCheckPoint;
      if (chunkWriter.checkIsChunkSizeOverThreshold(targetChunkSize, targetChunkPointNum, false)) {
        sealChunk(fileWriter, chunkWriter, subTaskId);
      }
    }
  }

  protected long getChunkSize(Chunk chunk) {
    return (long) chunk.getHeader().getSerializedSize() + chunk.getHeader().getDataSize();
  }

  protected void checkPreviousTimestamp(long currentWritingTimestamp, int subTaskId) {
    if (lastTimeSet[subTaskId] && currentWritingTimestamp <= lastTime[subTaskId]) {
      throw new CompactionLastTimeCheckFailedException(
          deviceId.toString() + IoTDBConstant.PATH_SEPARATOR + measurementId[subTaskId],
          currentWritingTimestamp,
          lastTime[subTaskId]);
    }
  }

  public abstract void setSchemaForAllTargetFile(List<Schema> schemas);

  public void setCompactionTaskSummary(CompactionTaskSummary compactionTaskSummary) {
    this.compactionTaskSummary = compactionTaskSummary;
  }
}
