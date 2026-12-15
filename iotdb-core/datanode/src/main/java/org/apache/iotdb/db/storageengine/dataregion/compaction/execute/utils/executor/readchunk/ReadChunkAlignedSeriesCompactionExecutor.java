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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk;

import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.utils.MetadataUtils;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionLastTimeCheckFailedException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.ModifiedStatus;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.AlignedSeriesBatchCompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactionAlignedPageLazyLoadPointReader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.loader.ChunkLoader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.loader.InstantChunkLoader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.loader.InstantPageLoader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.loader.PageLoader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.io.CompactionTsFileReader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.io.CompactionTsFileWriter;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.read.reader.page.TimePageReader;
import org.apache.tsfile.read.reader.page.ValuePageReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ReadChunkAlignedSeriesCompactionExecutor {

  protected final IDeviceID device;
  protected final LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
      readerAndChunkMetadataList;
  protected final TsFileResource targetResource;
  protected final CompactionTsFileWriter writer;

  protected AlignedChunkWriterImpl chunkWriter;
  protected IMeasurementSchema timeSchema;
  protected List<IMeasurementSchema> schemaList;
  protected ReadChunkAlignedSeriesCompactionFlushController flushController;
  protected final CompactionTaskSummary summary;
  protected final boolean ignoreAllNullRows;

  private long lastWriteTimestamp;
  private boolean lastWriteTimestampSet = false;

  public ReadChunkAlignedSeriesCompactionExecutor(
      String database,
      IDeviceID device,
      TsFileResource targetResource,
      LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
          readerAndChunkMetadataList,
      CompactionTsFileWriter writer,
      CompactionTaskSummary summary,
      boolean ignoreAllNullRows)
      throws IOException {
    this.device = device;
    this.readerAndChunkMetadataList = readerAndChunkMetadataList;
    this.writer = writer;
    this.targetResource = targetResource;
    this.summary = summary;
    this.ignoreAllNullRows = ignoreAllNullRows;
    if (PathUtils.isTableModelDatabase(database)) {
      collectValueColumnSchemaListForTable(database);
    } else {
      collectValueColumnSchemaListForTree();
    }
    fillAlignedChunkMetadataToMatchSchemaList();
    int compactionFileLevel =
        Integer.parseInt(this.targetResource.getTsFile().getName().split("-")[2]);
    flushController = new ReadChunkAlignedSeriesCompactionFlushController(compactionFileLevel);
    this.chunkWriter = constructAlignedChunkWriter();
  }

  // used for batched column compaction
  public ReadChunkAlignedSeriesCompactionExecutor(
      IDeviceID device,
      TsFileResource targetResource,
      LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
          readerAndChunkMetadataList,
      CompactionTsFileWriter writer,
      CompactionTaskSummary summary,
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      boolean ignoreAllNullRows) {
    this.device = device;
    this.readerAndChunkMetadataList = readerAndChunkMetadataList;
    this.writer = writer;
    this.targetResource = targetResource;
    this.summary = summary;
    int compactionFileLevel =
        Integer.parseInt(this.targetResource.getTsFile().getName().split("-")[2]);
    flushController = new ReadChunkAlignedSeriesCompactionFlushController(compactionFileLevel);
    this.timeSchema = timeSchema;
    this.schemaList = valueSchemaList;
    this.chunkWriter = constructAlignedChunkWriter();
    this.ignoreAllNullRows = ignoreAllNullRows;
  }

  private void collectValueColumnSchemaListForTable(String database) throws IOException {
    TSFileConfig tsFileConfig = TSFileDescriptor.getInstance().getConfig();
    TsTable tsTable =
        DataNodeTableCache.getInstance().getTable(database, device.getTableName(), false);
    Map<String, IMeasurementSchema> measurementSchemaMap = new HashMap<>();
    Iterator<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>> iterator =
        readerAndChunkMetadataList.descendingIterator();
    while (iterator.hasNext()) {
      Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>> pair = iterator.next();
      CompactionTsFileReader reader = (CompactionTsFileReader) pair.getLeft();
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList = pair.getRight();
      for (AbstractAlignedChunkMetadata alignedChunkMetadata : alignedChunkMetadataList) {
        if (alignedChunkMetadata == null) {
          continue;
        }
        if (timeSchema == null) {
          timeSchema =
              new MeasurementSchema(
                  alignedChunkMetadata.getTimeChunkMetadata().getMeasurementUid(),
                  alignedChunkMetadata.getTimeChunkMetadata().getDataType(),
                  TSEncoding.valueOf(tsFileConfig.getTimeEncoder()),
                  tsFileConfig.getCompressor());
        }
        for (IChunkMetadata chunkMetadata : alignedChunkMetadata.getValueChunkMetadataList()) {
          if (chunkMetadata == null
              || measurementSchemaMap.containsKey(chunkMetadata.getMeasurementUid())) {
            continue;
          }
          TsTableColumnSchema schemaInTsTable = null;
          if (tsTable != null) {
            schemaInTsTable = tsTable.getColumnSchema(chunkMetadata.getMeasurementUid());
          }
          IMeasurementSchema measurementSchema;
          if (schemaInTsTable == null) {
            ChunkHeader chunkHeader =
                reader.readChunkHeader(chunkMetadata.getOffsetOfChunkHeader());
            measurementSchema =
                new MeasurementSchema(
                    chunkHeader.getMeasurementID(),
                    chunkHeader.getDataType(),
                    chunkHeader.getEncodingType(),
                    chunkHeader.getCompressionType());
          } else {
            measurementSchema = schemaInTsTable.getMeasurementSchema();
          }
          measurementSchemaMap.put(chunkMetadata.getMeasurementUid(), measurementSchema);
        }
      }
    }
    this.schemaList =
        measurementSchemaMap.values().stream()
            .sorted(Comparator.comparing(IMeasurementSchema::getMeasurementName))
            .collect(Collectors.toList());
  }

  private void collectValueColumnSchemaListForTree() throws IOException {
    Map<String, Pair<IMeasurementSchema, Boolean>> measurementSchemaMap = new HashMap<>();
    List<Pair<IMeasurementSchema, Boolean>> measurementSchemasNeedToUpdate = new ArrayList<>();
    List<String> measurementNamesNeedToUpdate = new ArrayList<>();
    Iterator<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>> iterator =
        readerAndChunkMetadataList.descendingIterator();
    while (iterator.hasNext()) {
      Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>> pair = iterator.next();
      CompactionTsFileReader reader = (CompactionTsFileReader) pair.getLeft();
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList = pair.getRight();
      for (AbstractAlignedChunkMetadata alignedChunkMetadata : alignedChunkMetadataList) {
        if (alignedChunkMetadata == null) {
          continue;
        }
        if (timeSchema == null) {
          ChunkMetadata timeChunkMetadata =
              (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata();
          ChunkHeader timeChunkHeader =
              reader.readChunkHeader(timeChunkMetadata.getOffsetOfChunkHeader());
          timeSchema =
              new MeasurementSchema(
                  timeChunkHeader.getMeasurementID(),
                  timeChunkHeader.getDataType(),
                  timeChunkHeader.getEncodingType(),
                  timeChunkHeader.getCompressionType());
        }

        for (IChunkMetadata chunkMetadata : alignedChunkMetadata.getValueChunkMetadataList()) {
          if (chunkMetadata == null) {
            continue;
          }
          Pair<IMeasurementSchema, Boolean> measurementSchema =
              measurementSchemaMap.get(chunkMetadata.getMeasurementUid());
          if (measurementSchema == null) {
            ChunkHeader chunkHeader =
                reader.readChunkHeader(chunkMetadata.getOffsetOfChunkHeader());
            IMeasurementSchema schema =
                new MeasurementSchema(
                    chunkHeader.getMeasurementID(),
                    chunkHeader.getDataType(),
                    chunkHeader.getEncodingType(),
                    chunkHeader.getCompressionType());
            measurementSchemaMap.put(chunkMetadata.getMeasurementUid(), new Pair<>(schema, false));
            continue;
          }
          if (measurementSchema.getLeft().getType() != chunkMetadata.getDataType()
              && !measurementSchema.getRight()) {
            measurementSchema.setRight(true);
            measurementSchemasNeedToUpdate.add(measurementSchema);
            measurementNamesNeedToUpdate.add(chunkMetadata.getMeasurementUid());
          }
        }
      }
    }

    List<IMeasurementSchema> latestMeasurementSchemas =
        CompactionUtils.getLatestMeasurementSchemasForTreeModel(
            device, measurementNamesNeedToUpdate);
    for (int i = 0; i < measurementSchemasNeedToUpdate.size(); i++) {
      IMeasurementSchema latestMeasurementSchema = latestMeasurementSchemas.get(i);
      if (latestMeasurementSchema == null) {
        continue;
      }
      Pair<IMeasurementSchema, Boolean> pair = measurementSchemasNeedToUpdate.get(i);
      pair.setLeft(latestMeasurementSchema);
    }

    this.schemaList =
        measurementSchemaMap.values().stream()
            .map(Pair::getLeft)
            .sorted(Comparator.comparing(IMeasurementSchema::getMeasurementName))
            .collect(Collectors.toList());
  }

  private void fillAlignedChunkMetadataToMatchSchemaList() {
    for (Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>> pair :
        readerAndChunkMetadataList) {
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList = pair.getRight();
      for (int i = 0; i < alignedChunkMetadataList.size(); i++) {
        AbstractAlignedChunkMetadata alignedChunkMetadata = alignedChunkMetadataList.get(i);
        alignedChunkMetadataList.set(
            i,
            AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
                alignedChunkMetadata, schemaList));
      }
    }
  }

  protected AlignedChunkWriterImpl constructAlignedChunkWriter() {
    return new AlignedChunkWriterImpl(
        timeSchema, schemaList, EncryptUtils.getEncryptParameter(writer.getEncryptParameter()));
  }

  public void execute() throws IOException, PageException {
    for (Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>> readerListPair :
        readerAndChunkMetadataList) {
      TsFileSequenceReader reader = readerListPair.left;
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList = readerListPair.right;

      if (reader instanceof CompactionTsFileReader) {
        ((CompactionTsFileReader) reader).markStartOfAlignedSeries();
      }
      for (AbstractAlignedChunkMetadata alignedChunkMetadata : alignedChunkMetadataList) {
        compactWithAlignedChunk(reader, alignedChunkMetadata);
      }
      if (reader instanceof CompactionTsFileReader) {
        ((CompactionTsFileReader) reader).markEndOfAlignedSeries();
      }
    }

    if (!chunkWriter.isEmpty()) {
      flushCurrentChunkWriter();
    }
  }

  private void compactWithAlignedChunk(
      TsFileSequenceReader reader, AbstractAlignedChunkMetadata alignedChunkMetadata)
      throws IOException, PageException {
    ChunkLoader timeChunk =
        getChunkLoader(reader, (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
    List<ChunkLoader> valueChunks = new ArrayList<>(schemaList.size());
    long pointNum = 0;
    for (int i = 0; i < alignedChunkMetadata.getValueChunkMetadataList().size(); i++) {
      IChunkMetadata chunkMetadata = alignedChunkMetadata.getValueChunkMetadataList().get(i);
      if (chunkMetadata == null
          || !MetadataUtils.canAlter(chunkMetadata.getDataType(), schemaList.get(i).getType())) {
        valueChunks.add(getChunkLoader(reader, null));
        continue;
      }
      if (chunkMetadata != null && chunkMetadata.getDataType() != schemaList.get(i).getType()) {
        chunkMetadata.setNewType(schemaList.get(i).getType());
        valueChunks.add(
            getRewriteValueChunkLoader(
                reader, (ChunkMetadata) chunkMetadata, timeChunk.getChunk()));
      } else {
        valueChunks.add(getChunkLoader(reader, (ChunkMetadata) chunkMetadata));
      }
      pointNum += chunkMetadata.getStatistics().getCount();
    }
    summary.increaseProcessPointNum(pointNum);
    if (flushController.canFlushCurrentChunkWriter()) {
      flushCurrentChunkWriter();
    }
    if (flushController.canCompactCurrentChunkByDirectlyFlush(timeChunk, valueChunks)) {
      compactAlignedChunkByFlush(timeChunk, valueChunks);
    } else {
      compactAlignedChunkByDeserialize(timeChunk, valueChunks);
    }
  }

  protected ChunkLoader getChunkLoader(TsFileSequenceReader reader, ChunkMetadata chunkMetadata)
      throws IOException {
    if (chunkMetadata == null || chunkMetadata.getStatistics().getCount() == 0) {
      return new InstantChunkLoader();
    }
    Chunk chunk = reader.readMemChunk(chunkMetadata);
    return new InstantChunkLoader(reader.getFileName(), chunkMetadata, chunk);
  }

  protected ChunkLoader getRewriteValueChunkLoader(
      TsFileSequenceReader reader, ChunkMetadata chunkMetadata, Chunk timeChunk)
      throws IOException {
    if (chunkMetadata == null || chunkMetadata.getStatistics().getCount() == 0) {
      return new InstantChunkLoader();
    }
    Chunk chunk = reader.readMemChunk(chunkMetadata).rewrite(chunkMetadata.getNewType(), timeChunk);

    if (chunkMetadata.getNewType() != null) {
      chunkMetadata.setTsDataType(chunkMetadata.getNewType());

      Statistics<?> statistics = Statistics.getStatsByType(chunkMetadata.getNewType());
      statistics.mergeStatistics(chunk.getChunkStatistic());
      chunkMetadata.setStatistics(statistics);
    }
    return new InstantChunkLoader(reader.getFileName(), chunkMetadata, chunk);
  }

  protected void flushCurrentChunkWriter() throws IOException {
    chunkWriter.sealCurrentPage();
    writer.writeChunk(chunkWriter);
  }

  protected void compactAlignedChunkByFlush(ChunkLoader timeChunk, List<ChunkLoader> valueChunks)
      throws IOException {
    writer.markStartingWritingAligned();
    checkAndUpdatePreviousTimestamp(timeChunk.getChunkMetadata().getStartTime());
    if (timeChunk.getChunkMetadata().getStartTime() != timeChunk.getChunkMetadata().getEndTime()) {
      checkAndUpdatePreviousTimestamp(timeChunk.getChunkMetadata().getEndTime());
    }
    writer.writeChunk(timeChunk.getChunk(), timeChunk.getChunkMetadata());
    timeChunk.clear();
    int nonEmptyChunkNum = 1;
    for (int i = 0; i < valueChunks.size(); i++) {
      ChunkLoader valueChunk = valueChunks.get(i);
      if (valueChunk.isEmpty()) {
        IMeasurementSchema schema = schemaList.get(i);
        writer.writeEmptyValueChunk(
            schema.getMeasurementName(),
            schema.getCompressor(),
            schema.getType(),
            schema.getEncodingType(),
            Statistics.getStatsByType(schema.getType()));
        continue;
      }
      nonEmptyChunkNum++;
      writer.writeChunk(valueChunk.getChunk(), valueChunk.getChunkMetadata());
      valueChunk.clear();
    }
    summary.increaseDirectlyFlushChunkNum(nonEmptyChunkNum);
    writer.markEndingWritingAligned();
  }

  private void compactAlignedChunkByDeserialize(
      ChunkLoader timeChunk, List<ChunkLoader> valueChunks) throws PageException, IOException {
    List<PageLoader> timeColumnPageList = timeChunk.getPages();
    List<List<PageLoader>> pageListOfAllValueColumns = new ArrayList<>(valueChunks.size());
    int nonEmptyChunkNum = 1;
    for (ChunkLoader valueChunk : valueChunks) {
      if (!valueChunk.isEmpty()) {
        nonEmptyChunkNum++;
      }
      List<PageLoader> valueColumnPageList = valueChunk.getPages();
      pageListOfAllValueColumns.add(valueColumnPageList);
      valueChunk.clear();
    }
    summary.increaseDeserializedChunkNum(nonEmptyChunkNum);

    for (int i = 0; i < timeColumnPageList.size(); i++) {
      PageLoader timePage = timeColumnPageList.get(i);
      List<PageLoader> valuePages = new ArrayList<>(valueChunks.size());
      for (List<PageLoader> pageListOfValueColumn : pageListOfAllValueColumns) {
        valuePages.add(
            pageListOfValueColumn.isEmpty() ? getEmptyPage() : pageListOfValueColumn.get(i));
      }

      // used for tree model
      if (ignoreAllNullRows && isAllValuePageEmpty(timePage, valuePages)) {
        continue;
      }
      // used for table model deletion
      if (!ignoreAllNullRows && timePage.isEmpty()) {
        continue;
      }

      if (flushController.canFlushCurrentChunkWriter()) {
        flushCurrentChunkWriter();
      }
      if (flushController.canCompactCurrentPageByDirectlyFlush(timePage, valuePages)) {
        chunkWriter.sealCurrentPage();
        compactAlignedPageByFlush(timePage, valuePages);
      } else {
        compactAlignedPageByDeserialize(timePage, valuePages);
      }
    }
  }

  protected boolean isAllValuePageEmpty(PageLoader timePage, List<PageLoader> valuePages) {
    for (PageLoader valuePage : valuePages) {
      if (!valuePage.isEmpty()) {
        return false;
      }
    }
    return true;
  }

  private PageLoader getEmptyPage() {
    return new InstantPageLoader();
  }

  protected void compactAlignedPageByFlush(PageLoader timePage, List<PageLoader> valuePageLoaders)
      throws PageException, IOException {
    int nonEmptyPage = 1;
    checkAndUpdatePreviousTimestamp(timePage.getHeader().getStartTime());
    if (timePage.getHeader().getStartTime() != timePage.getHeader().getEndTime()) {
      checkAndUpdatePreviousTimestamp(timePage.getHeader().getEndTime());
    }
    timePage.flushToTimeChunkWriter(chunkWriter);
    for (int i = 0; i < valuePageLoaders.size(); i++) {
      PageLoader valuePage = valuePageLoaders.get(i);
      if (!valuePage.isEmpty()) {
        nonEmptyPage++;
      }
      valuePage.flushToValueChunkWriter(chunkWriter, i);
    }
    summary.increaseDirectlyFlushPageNum(nonEmptyPage);
  }

  private void compactAlignedPageByDeserialize(PageLoader timePage, List<PageLoader> valuePages)
      throws IOException {
    PageHeader timePageHeader = timePage.getHeader();
    ByteBuffer uncompressedTimePageData = timePage.getUnCompressedData();
    Decoder timeDecoder = Decoder.getDecoderByType(timePage.getEncoding(), TSDataType.INT64);
    TimePageReader timePageReader =
        new TimePageReader(timePageHeader, uncompressedTimePageData, timeDecoder);
    timePageReader.setDeleteIntervalList(timePage.getDeleteIntervalList());
    // Keep the original page indexes. ValuePageReader uses these indexes to consume the encoded
    // values, while the keep mask determines which positions are appended to the output columns.
    long[] timestamps = timePageReader.nextTimeBatch();
    timePage.clear();

    List<ValuePageReader> valuePageReaders = new ArrayList<>(valuePages.size());
    // These lists use the value-column index as their key. A null bitmap means that the source
    // column page is empty, and a null deletion mask means that the page has no value deletions.
    List<ByteBuffer> valueBitmaps = new ArrayList<>(valuePages.size());
    List<boolean[]> valueDeleted = new ArrayList<>(valuePages.size());
    int nonEmptyPageNum = 1;
    for (int i = 0; i < valuePages.size(); i++) {
      PageLoader valuePage = valuePages.get(i);
      ValuePageReader valuePageReader = null;
      ByteBuffer bitmap = null;
      boolean[] deleted = null;
      if (!valuePage.isEmpty()) {
        ByteBuffer uncompressedValuePageData = valuePage.getUnCompressedData();
        bitmap = getValueBitmapView(uncompressedValuePageData);
        valuePageReader =
            new ValuePageReader(
                valuePage.getHeader(),
                uncompressedValuePageData,
                valuePage.getDataType(),
                Decoder.getDecoderByType(valuePage.getEncoding(), valuePage.getDataType()));
        valuePageReader.setDeleteIntervalList(valuePage.getDeleteIntervalList());
        if (valuePage.getDeleteIntervalList() != null
            && !valuePage.getDeleteIntervalList().isEmpty()) {
          // The deletion mask is indexed by the original time-page position, just like the
          // keep mask passed to writeColumnBuilderWithNextBatch.
          deleted = new boolean[timestamps.length];
          valuePageReader.fillIsDeleted(timestamps, deleted);
        }
        nonEmptyPageNum++;
      }
      valuePage.clear();
      valuePageReaders.add(valuePageReader);
      valueBitmaps.add(bitmap);
      valueDeleted.add(deleted);
    }
    summary.increaseDeserializedPageNum(nonEmptyPageNum);

    // A row mask is only needed when a value deletion or row filtering removes data. Compacting
    // timestamps in place avoids another page-sized array when every row is retained.
    boolean hasValueDeletions = false;
    for (boolean[] deleted : valueDeleted) {
      if (deleted != null) {
        for (boolean isDeleted : deleted) {
          if (isDeleted) {
            hasValueDeletions = true;
            break;
          }
        }
      }
      if (hasValueDeletions) {
        break;
      }
    }
    boolean[] keep = hasValueDeletions ? new boolean[timestamps.length] : null;
    int keptPointNum = 0;
    for (int i = 0; i < timestamps.length; i++) {
      // Filter rows before building columns so every value column receives the same compacted
      // position sequence. This also avoids creating a vector object for each retained row.
      long timestamp = timestamps[i];
      if (timePageReader.isDeleted(timestamp)
          || (shouldIgnoreAllNullRowsInPage()
              && isAllNullValueAtRow(i, valueBitmaps, valueDeleted))) {
        if (keep == null) {
          // Every earlier row was retained, so initialize their mask entries as kept.
          keep = new boolean[timestamps.length];
          Arrays.fill(keep, 0, i, true);
        }
        continue;
      }
      if (keep != null) {
        keep[i] = true;
      }
      timestamps[keptPointNum++] = timestamp;
      checkAndUpdatePreviousTimestamp(timestamp);
    }

    if (keptPointNum > 0) {
      Column[] valueColumns = new Column[valuePageReaders.size()];
      for (int i = 0; i < valuePageReaders.size(); i++) {
        ValuePageReader valuePageReader = valuePageReaders.get(i);
        if (valuePageReader == null) {
          valueColumns[i] =
              Type.fromTsDataType(schemaList.get(i).getType()).createNullColumn(keptPointNum);
          continue;
        }
        ColumnBuilder columnBuilder =
            Type.fromTsDataType(schemaList.get(i).getType()).createColumnBuilder(keptPointNum);
        if (keep == null) {
          valuePageReader.writeColumnBuilderWithNextBatch(0, timestamps.length, columnBuilder);
        } else {
          valuePageReader.writeColumnBuilderWithNextBatch(
              timestamps.length, columnBuilder, keep, valueDeleted.get(i));
        }
        valueColumns[i] = columnBuilder.build();
      }
      chunkWriter.write(
          new TimeColumn(
              keptPointNum,
              keptPointNum == timestamps.length
                  ? timestamps
                  : Arrays.copyOf(timestamps, keptPointNum)),
          valueColumns,
          keptPointNum);
    }
    summary.increaseRewritePointNum((long) keptPointNum * schemaList.size());

    if (flushController.canFlushCurrentChunkWriter()) {
      flushCurrentChunkWriter();
    }
  }

  private ByteBuffer getValueBitmapView(ByteBuffer uncompressedValuePageData) {
    // ValuePageReader copies this bitmap into its own array. Read the bitmap length and take a
    // read-only slice from the same page buffer so all-null detection does not make another copy.
    ByteBuffer bitmapView = uncompressedValuePageData.duplicate();
    int valueCount = ReadWriteIOUtils.readInt(bitmapView);
    int bitmapSize = (valueCount + Byte.SIZE - 1) / Byte.SIZE;
    bitmapView.limit(bitmapView.position() + bitmapSize);
    return bitmapView.slice().asReadOnlyBuffer();
  }

  private boolean isAllNullValueAtRow(
      int rowIndex, List<ByteBuffer> valueBitmaps, List<boolean[]> valueDeleted) {
    // TsFile bitmaps use the high bit for the first row in each byte. A set bit means that the
    // value is present, unless the corresponding value deletion mask removes it.
    for (int i = 0; i < valueBitmaps.size(); i++) {
      ByteBuffer bitmap = valueBitmaps.get(i);
      boolean[] deleted = valueDeleted.get(i);
      if (bitmap != null
          && (bitmap.get(rowIndex / Byte.SIZE) & (0x80 >>> (rowIndex % Byte.SIZE))) != 0
          && (deleted == null || !deleted[rowIndex])) {
        return false;
      }
    }
    return true;
  }

  protected boolean shouldIgnoreAllNullRowsInPage() {
    // Batched executors override this because each executor sees only part of the value columns.
    // The first batch decides whether a complete aligned row is all null.
    return ignoreAllNullRows;
  }

  protected IPointReader getPointReader(
      TimePageReader timePageReader, List<ValuePageReader> valuePageReaders) throws IOException {
    return new CompactionAlignedPageLazyLoadPointReader(
        timePageReader, valuePageReaders, this.ignoreAllNullRows);
  }

  protected void checkAndUpdatePreviousTimestamp(long currentWritingTimestamp) {
    if (lastWriteTimestampSet && currentWritingTimestamp <= lastWriteTimestamp) {
      throw new CompactionLastTimeCheckFailedException(
          device.toString(), currentWritingTimestamp, lastWriteTimestamp);
    } else {
      lastWriteTimestamp = currentWritingTimestamp;
      lastWriteTimestampSet = true;
    }
  }

  protected class ReadChunkAlignedSeriesCompactionFlushController {
    private static final int largeFileLevelSeparator = 2;
    private final int compactionTargetFileLevel;
    private final long targetChunkPointNum;
    private final long targetChunkSize;
    private final long targetPagePointNum;
    private final long targetPageSize;

    public ReadChunkAlignedSeriesCompactionFlushController(int compactionFileLevel) {
      this.compactionTargetFileLevel = compactionFileLevel;
      this.targetChunkSize = IoTDBDescriptor.getInstance().getConfig().getTargetChunkSize();
      this.targetChunkPointNum = IoTDBDescriptor.getInstance().getConfig().getTargetChunkPointNum();
      this.targetPageSize = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
      this.targetPagePointNum =
          TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    }

    public boolean canCompactCurrentChunkByDirectlyFlush(
        ChunkLoader timeChunk, List<ChunkLoader> valueChunks) throws IOException {
      return canFlushCurrentChunkWriter() && canFlushChunk(timeChunk, valueChunks);
    }

    protected boolean canFlushCurrentChunkWriter() {
      return chunkWriter.checkIsChunkSizeOverThreshold(targetChunkSize, targetChunkPointNum, true);
    }

    private boolean canFlushChunk(ChunkLoader timeChunk, List<ChunkLoader> valueChunks)
        throws IOException {
      if (timeChunk.getModifiedStatus() == ModifiedStatus.PARTIAL_DELETED) {
        return false;
      }
      boolean largeEnough =
          timeChunk.getHeader().getDataSize() >= targetChunkSize
              || timeChunk.getChunkMetadata().getNumOfPoints() >= targetChunkPointNum;
      if (timeSchema.getEncodingType() != timeChunk.getHeader().getEncodingType()
          || timeSchema.getCompressor() != timeChunk.getHeader().getCompressionType()) {
        return false;
      }
      for (int i = 0; i < valueChunks.size(); i++) {
        ChunkLoader valueChunk = valueChunks.get(i);
        if (valueChunk.isEmpty()) {
          continue;
        }
        IMeasurementSchema schema = schemaList.get(i);
        if (schema.getEncodingType() != valueChunk.getHeader().getEncodingType()
            || schema.getCompressor() != valueChunk.getHeader().getCompressionType()) {
          return false;
        }
        if (valueChunk.getModifiedStatus() == ModifiedStatus.PARTIAL_DELETED) {
          return false;
        }
        if (valueChunk.getHeader().getDataSize() >= targetChunkSize) {
          largeEnough = true;
        }
      }
      return largeEnough;
    }

    protected boolean canCompactCurrentPageByDirectlyFlush(
        PageLoader timePage, List<PageLoader> valuePages) {
      boolean isHighLevelCompaction = compactionTargetFileLevel > largeFileLevelSeparator;
      if (isHighLevelCompaction) {
        return canFlushPage(timePage, valuePages);
      } else {
        return canSealCurrentPageWriter() && canFlushPage(timePage, valuePages);
      }
    }

    private boolean canSealCurrentPageWriter() {
      return chunkWriter.checkIsUnsealedPageOverThreshold(targetPageSize, targetPagePointNum, true);
    }

    private boolean canFlushPage(PageLoader timePage, List<PageLoader> valuePages) {
      if (timePage.getModifiedStatus() == ModifiedStatus.PARTIAL_DELETED) {
        return false;
      }
      long count = timePage.getHeader().getStatistics().getCount();
      boolean largeEnough =
          count >= targetPagePointNum
              || Math.max(
                      estimateMemorySizeAsPageWriter(timePage),
                      timePage.getHeader().getUncompressedSize())
                  >= targetPageSize;
      if (timeSchema.getEncodingType() != timePage.getEncoding()
          || timeSchema.getCompressor() != timePage.getCompressionType()) {
        return false;
      }
      for (int i = 0; i < valuePages.size(); i++) {
        PageLoader valuePage = valuePages.get(i);
        if (valuePage.isEmpty()) {
          continue;
        }
        IMeasurementSchema schema = schemaList.get(i);
        if (schema.getCompressor() != valuePage.getCompressionType()
            || schema.getEncodingType() != valuePage.getEncoding()) {
          return false;
        }
        if (valuePage.getModifiedStatus() == ModifiedStatus.PARTIAL_DELETED) {
          return false;
        }
        if (Math.max(
                valuePage.getHeader().getUncompressedSize(),
                estimateMemorySizeAsPageWriter(valuePage))
            >= targetPageSize) {
          largeEnough = true;
        }
      }
      return largeEnough;
    }

    private long estimateMemorySizeAsPageWriter(PageLoader pageLoader) {
      long count = pageLoader.getHeader().getStatistics().getCount();
      TSDataType dataType = pageLoader.getDataType();
      long size =
          dataType.isBinary()
              ? pageLoader.getHeader().getUncompressedSize()
              : count
                  * (dataType == TSDataType.VECTOR
                      ? Long.BYTES
                      : Type.fromTsDataType(dataType).estimateValueSize());
      // Due to the fact that the page writer in memory includes some other objects
      // and has a special calculation method, the estimated size will actually be
      // larger. So we simply adopt the method of multiplying by 1.05 times. If this
      // is not done, the result here might be close to the target page size but
      // slightly smaller.
      return (long) (size * 1.05);
    }
  }
}
