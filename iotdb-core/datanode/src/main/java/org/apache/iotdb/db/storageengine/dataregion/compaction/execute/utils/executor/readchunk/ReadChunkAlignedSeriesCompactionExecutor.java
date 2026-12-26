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
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactionAlignedChunkWriter;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.readchunk.AlignedPageRowSelection.RowSelectionPolicy;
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
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.page.TimePageReader;
import org.apache.tsfile.read.reader.page.ValuePageReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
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

  protected CompactionAlignedChunkWriter chunkWriter;
  protected IMeasurementSchema timeSchema;
  protected List<IMeasurementSchema> schemaList;
  protected ReadChunkAlignedSeriesCompactionFlushController flushController;
  protected final CompactionTaskSummary summary;
  protected final boolean ignoreAllNullRows;
  private final RowSelectionPolicy rowSelectionPolicy;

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
    this.rowSelectionPolicy =
        ignoreAllNullRows
            ? RowSelectionPolicy.FILTER_ALL_NULL_ROWS
            : RowSelectionPolicy.PRESERVE_ROWS;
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
    this(
        device,
        targetResource,
        readerAndChunkMetadataList,
        writer,
        summary,
        timeSchema,
        valueSchemaList,
        ignoreAllNullRows,
        RowSelectionPolicy.PRESERVE_ROWS);
  }

  public ReadChunkAlignedSeriesCompactionExecutor(
      IDeviceID device,
      TsFileResource targetResource,
      LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
          readerAndChunkMetadataList,
      CompactionTsFileWriter writer,
      CompactionTaskSummary summary,
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      boolean ignoreAllNullRows,
      RowSelectionPolicy rowSelectionPolicy) {
    this(
        device,
        targetResource,
        readerAndChunkMetadataList,
        writer,
        summary,
        timeSchema,
        valueSchemaList,
        ignoreAllNullRows,
        rowSelectionPolicy,
        null);
  }

  protected ReadChunkAlignedSeriesCompactionExecutor(
      IDeviceID device,
      TsFileResource targetResource,
      LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
          readerAndChunkMetadataList,
      CompactionTsFileWriter writer,
      CompactionTaskSummary summary,
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      boolean ignoreAllNullRows,
      RowSelectionPolicy rowSelectionPolicy,
      CompactionAlignedChunkWriter chunkWriter) {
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
    this.chunkWriter = chunkWriter == null ? constructAlignedChunkWriter() : chunkWriter;
    this.ignoreAllNullRows = ignoreAllNullRows;
    this.rowSelectionPolicy = rowSelectionPolicy;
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

  protected CompactionAlignedChunkWriter constructAlignedChunkWriter() {
    return new CompactionAlignedChunkWriter(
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
    Chunk chunk = reader.readMemChunk(chunkMetadata).decryptToPlaintext();
    return new InstantChunkLoader(reader.getFileName(), chunkMetadata, chunk);
  }

  protected ChunkLoader getRewriteValueChunkLoader(
      TsFileSequenceReader reader, ChunkMetadata chunkMetadata, Chunk timeChunk)
      throws IOException {
    if (chunkMetadata == null || chunkMetadata.getStatistics().getCount() == 0) {
      return new InstantChunkLoader();
    }
    Chunk sourceChunk = reader.readMemChunk(chunkMetadata).decryptToPlaintext();
    Chunk chunk =
        chunkMetadata.getNewType() != null
            ? sourceChunk.rewrite(chunkMetadata.getNewType(), timeChunk)
            : sourceChunk;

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

      // A fully deleted time page has no live timestamps regardless of value pages.
      if (timePage.isEmpty()) {
        continue;
      }
      // used for tree model
      if (ignoreAllNullRows && isAllValuePageEmpty(timePage, valuePages)) {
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
    // Keep source row indexes until each value column has been decoded. Row selection and value
    // decoding both refer to the original positions in these timestamps.
    long[] timestamps = timePageReader.nextTimeBatch();
    timePage.clear();

    int keptPointCount;
    try {
      keptPointCount = writeDecodedPage(timestamps, timePageReader, valuePages);
    } finally {
      for (PageLoader page : valuePages) {
        page.clear();
      }
    }
    summary.increaseRewritePointNum((long) keptPointCount * schemaList.size());

    if (flushController.canFlushCurrentChunkWriter()) {
      flushCurrentChunkWriter();
    }
  }

  private int writeDecodedPage(
      long[] timestamps, TimePageReader timePageReader, List<PageLoader> valuePages)
      throws IOException {
    RowSelectionPolicy policy = rowSelectionPolicy;
    boolean hasValueDeletions = false;
    int nonEmptyPageNum = 1;
    for (PageLoader page : valuePages) {
      if (page.isEmpty()) {
        continue;
      }
      nonEmptyPageNum++;
      hasValueDeletions |= page.getModifiedStatus() == ModifiedStatus.PARTIAL_DELETED;
      // One unmodified column with a value at every timestamp rules out all-null rows.
      if (policy == RowSelectionPolicy.FILTER_ALL_NULL_ROWS
          && page.getModifiedStatus() == ModifiedStatus.NONE_DELETED
          && page.getHeader().getNumOfValues() == timestamps.length) {
        policy = RowSelectionPolicy.PRESERVE_ROWS;
      }
    }
    summary.increaseDeserializedPageNum(nonEmptyPageNum);

    // ValuePageReader applies value deletions while decoding. Only the column path needs to
    // combine presence bitmaps before decoding to decide which positions to keep.
    boolean filterByBitmap =
        !hasValueDeletions && policy == RowSelectionPolicy.FILTER_ALL_NULL_ROWS;
    AlignedPageRowSelection.Builder selection =
        hasValueDeletions ? null : AlignedPageRowSelection.builder(timestamps, policy);
    ValuePageReader[] readers = new ValuePageReader[valuePages.size()];
    for (int i = 0; i < valuePages.size(); i++) {
      PageLoader page = valuePages.get(i);
      if (page.isEmpty()) {
        continue;
      }
      ByteBuffer data = page.getUnCompressedData();
      if (filterByBitmap) {
        selection.addValuePage(AlignedPageRowSelection.getValueBitmapView(data));
      }
      ValuePageReader reader =
          new ValuePageReader(
              page.getHeader(),
              data,
              page.getDataType(),
              Decoder.getDecoderByType(page.getEncoding(), page.getDataType()));
      reader.setDeleteIntervalList(page.getDeleteIntervalList());
      readers[i] = reader;
    }

    if (hasValueDeletions) {
      return writeRowsWithValueDeletions(timestamps, timePageReader, readers, policy);
    }

    List<TimeRange> timeDeletions = timePageReader.getDeleteIntervalList();
    AlignedPageRowSelection.Result rowSelection =
        timeDeletions == null || timeDeletions.isEmpty()
            ? selection.build(null)
            : selection.build(timePageReader::isDeleted);
    if (rowSelection.getKeptPointCount() > 0) {
      writeSelectedColumnBatch(timestamps, readers, rowSelection);
    }
    return rowSelection.getKeptPointCount();
  }

  private int writeRowsWithValueDeletions(
      long[] timestamps,
      TimePageReader timePageReader,
      ValuePageReader[] readers,
      RowSelectionPolicy policy)
      throws IOException {
    TsPrimitiveType[] values = new TsPrimitiveType[readers.length];
    int keptPointCount = 0;
    for (int rowIndex = 0; rowIndex < timestamps.length; rowIndex++) {
      long timestamp = timestamps[rowIndex];
      // Advance every decoder even for time-deleted rows so later values stay aligned.
      boolean keepRow = policy == RowSelectionPolicy.PRESERVE_ROWS;
      for (int i = 0; i < readers.length; i++) {
        ValuePageReader reader = readers[i];
        values[i] = reader == null ? null : nextValueOrNull(reader, timestamp, rowIndex);
        keepRow |= values[i] != null;
      }
      if (keepRow && !timePageReader.isDeleted(timestamp)) {
        checkAndUpdatePreviousTimestamp(timestamp);
        chunkWriter.write(timestamp, values);
        keptPointCount++;
      }
    }
    return keptPointCount;
  }

  private void writeSelectedColumnBatch(
      long[] timestamps, ValuePageReader[] readers, AlignedPageRowSelection.Result rowSelection)
      throws IOException {
    boolean[] keep = rowSelection.getKeepMask();
    int keptPointCount = rowSelection.getKeptPointCount();
    Column[] valueColumns = new Column[readers.length];
    for (int valueIndex = 0; valueIndex < readers.length; valueIndex++) {
      ValuePageReader reader = readers[valueIndex];
      if (reader == null) {
        continue;
      }
      ColumnBuilder columnBuilder =
          Type.fromTsDataType(schemaList.get(valueIndex).getType())
              .createColumnBuilder(keptPointCount);
      writeColumnBuilderWithNextBatch(reader, timestamps.length, keep, columnBuilder);
      valueColumns[valueIndex] = columnBuilder.build();
    }

    if (keep == null) {
      for (long timestamp : timestamps) {
        checkAndUpdatePreviousTimestamp(timestamp);
      }
    } else {
      // All columns have consumed their original row positions. The write index can only trail
      // the read index, and writeBatches ignores the unused suffix.
      int selectedIndex = 0;
      for (int rowIndex = 0; rowIndex < timestamps.length; rowIndex++) {
        if (keep[rowIndex]) {
          long timestamp = timestamps[rowIndex];
          checkAndUpdatePreviousTimestamp(timestamp);
          timestamps[selectedIndex++] = timestamp;
        }
      }
    }
    chunkWriter.writeBatches(timestamps, valueColumns, keptPointCount);
  }

  static TsPrimitiveType nextValueOrNull(ValuePageReader reader, long timestamp, int rowIndex)
      throws IOException {
    // ValuePageReader indexes its bitmap directly, so trailing time rows must bypass that lookup.
    return rowIndex < reader.getSize() ? reader.nextValue(timestamp, rowIndex) : null;
  }

  static void writeColumnBuilderWithNextBatch(
      ValuePageReader reader, int timeRowCount, boolean[] keep, ColumnBuilder columnBuilder)
      throws IOException {
    // ValuePageReader's column decoder also indexes the bitmap directly up to readEndIndex.
    int readEndIndex = Math.min(timeRowCount, reader.getSize());
    if (keep == null) {
      reader.writeColumnBuilderWithNextBatch(0, readEndIndex, columnBuilder);
      columnBuilder.appendNull(timeRowCount - readEndIndex);
      return;
    }

    // Missing trailing rows are null, but only retained rows belong in the output column.
    reader.writeColumnBuilderWithNextBatch(readEndIndex, columnBuilder, keep);
    for (int rowIndex = readEndIndex; rowIndex < timeRowCount; rowIndex++) {
      if (keep[rowIndex]) {
        columnBuilder.appendNull();
      }
    }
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
