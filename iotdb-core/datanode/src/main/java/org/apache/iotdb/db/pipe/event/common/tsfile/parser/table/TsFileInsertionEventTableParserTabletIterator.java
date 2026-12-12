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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.MetadataIndexNode;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.TsFileMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.controller.IMetadataQuerier;
import org.apache.tsfile.read.controller.MetadataQuerierByFileImpl;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Streams the tablets of a table-model TsFile. It drives the table/device/chunk traversal and
 * delegates page decoding to {@link ChunkDirectTabletReader}.
 */
public class TsFileInsertionEventTableParserTabletIterator
    implements Iterator<Tablet>, AutoCloseable {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventTableParserTabletIterator.class);

  private final long startTime;
  private final long endTime;

  // Used to read or record TSFileMeta tools or meta information
  private final TsFileSequenceReader reader;
  private final IMetadataQuerier metadataQuerier;
  private final TsFileMetadata fileMetadata;
  private final Iterator<Map.Entry<String, TableSchema>> filteredTableSchemaIterator;
  private final TabletStringInternPool tabletStringInternPool = new TabletStringInternPool();

  // For memory control
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTablet;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunkMeta;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTableSchema;

  // mods entry
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications;

  // Reads the pages of the current chunk group and decodes them straight into the tablet arrays
  private ChunkDirectTabletReader directReader;

  // The time that the last tablet took to be produced, reported as the cost of one tablet
  private long lastTabletBuildTimeNanos = -1;

  // The tablet that is being filled. The pipe keeps this iterator and retries the same parse after
  // it relieved memory pressure, so a tablet that is half filled when the next page or chunk group
  // cannot be allocated must stay here: otherwise the retry would start a new tablet while the
  // reader has already advanced past the rows of this one, and those rows would never be emitted
  private Tablet pendingTablet;
  private Binary[] pendingTabletDeviceTags;
  private long pendingTabletMemorySize;

  private final boolean hasMods;

  // Record the metadata information of the currently read Table
  private Iterator<Pair<IDeviceID, MetadataIndexNode>> deviceMetaIterator;
  private Iterator<AbstractAlignedChunkMetadata> chunkMetadataList;
  private IDeviceID pendingDeviceID;
  private List<AbstractAlignedChunkMetadata> pendingAlignedChunkMetadataList;
  private AbstractAlignedChunkMetadata currentChunkMetadata;
  private Binary[] encodedDeviceTags;
  private Chunk timeChunk;
  private long timeChunkSize;
  private int offset;

  // The memory of the tablet that the outer iterator buffers while this iterator builds the next
  // one: the two tablets are live at the same time, so both are charged to the tablet block
  private long bufferedTabletMemorySize;

  // Set by close(), so that a poll after the parser is closed returns false instead of reading
  // through the closed reader
  private boolean closed;

  // Whether the pages that the reader holds are charged to the page block already. The pages are
  // decoded before the block is resized, so a retry can find rows whose reservation is still due
  private boolean pageMemoryReserved;

  private long subsetCount;
  private long pageCount;
  private long chunkCount;
  private int maxSubsetColumns;
  private long maxSubsetChunkMemory;
  private long maxSubsetPageMemory;
  private int maxSubsetTablets;
  private int currentSubsetTablets;

  // The chunk of the column that did not fit into the current subset: the next subset of the same
  // chunk group starts with that column, so the chunk is kept instead of being read from the file
  // again, and is closed when the chunk group advances, on an error or when the parser is closed
  private Chunk pendingSubsetBoundaryChunk;
  private int pendingSubsetBoundaryOffset = -1;

  // Record the information of the currently read Table
  private String tableName;
  private IDeviceID deviceID;
  private List<ColumnCategory> columnTypes;
  private List<String> measurementList;
  private List<TSDataType> dataTypeList;
  private List<IMeasurementSchema> fieldSchemaList;
  private int deviceIdSize;

  private List<ModsOperationUtil.ModsInfo> modsInfoList;
  private ModsOperationUtil.ModsInfo timeModsInfo;

  // Used to record whether the same Tablet is generated when parsing starts. Different table
  // information cannot be placed in the same Tablet.
  private boolean isSameTableName;
  private boolean isSameDeviceID;

  public TsFileInsertionEventTableParserTabletIterator(
      final TsFileSequenceReader tsFileSequenceReader,
      final Predicate<Map.Entry<String, TableSchema>> predicate,
      final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTablet,
      final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData,
      final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk,
      final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunkMeta,
      final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTableSchema,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final long startTime,
      final long endTime)
      throws IOException {

    this.startTime = startTime;
    this.endTime = endTime;
    this.modifications = modifications;
    this.hasMods = modifications != null && !modifications.isEmpty();
    this.reader = tsFileSequenceReader;
    this.metadataQuerier = new MetadataQuerierByFileImpl(reader);
    fileMetadata = this.metadataQuerier.getWholeFileMetadata();
    final List<Map.Entry<String, TableSchema>> tableSchemaList =
        new ArrayList<>(fileMetadata.getTableSchemaMap().size());
    for (final Map.Entry<String, TableSchema> entry : fileMetadata.getTableSchemaMap().entrySet()) {
      if (predicate.test(entry)) {
        tableSchemaList.add(entry);
      }
    }

    this.allocatedMemoryBlockForTablet = allocatedMemoryBlockForTablet;
    this.allocatedMemoryBlockForBatchData = allocatedMemoryBlockForBatchData;
    this.allocatedMemoryBlockForChunk = allocatedMemoryBlockForChunk;
    this.allocatedMemoryBlockForChunkMeta = allocatedMemoryBlockForChunkMeta;
    this.allocatedMemoryBlockForTableSchema = allocatedMemoryBlockForTableSchema;

    long tableSchemaSize =
        fileMetadata.getBloomFilter() == null
            ? 0
            : fileMetadata.getBloomFilter().getRetainedSizeInBytes();
    for (Map.Entry<String, TableSchema> tableSchemaEntry : tableSchemaList) {
      tableSchemaSize +=
          tableSchemaEntry.getKey().length()
              + PipeMemoryWeightUtil.calculateTableSchemaBytesUsed(tableSchemaEntry.getValue());
    }
    if (tableSchemaSize > allocatedMemoryBlockForTableSchema.getMemoryUsageInBytes()) {
      this.allocatedMemoryBlockForTableSchema.forceResize(tableSchemaSize);
    }

    filteredTableSchemaIterator = tableSchemaList.iterator();
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    try {
      State state = State.CHECK_DATA;
      while (true) {
        switch (state) {
          case CHECK_DATA:
            if (directReader != null && directReader.hasCurrentRow()) {
              if (!pageMemoryReserved) {
                reserveCurrentPageMemory();
              }
              return true;
            }
          case INIT_DATA:
            if (directReader != null && loadNextPage()) {
              state = State.CHECK_DATA;
              break;
            }
          case INIT_CHUNK_READER:
            closeDirectReader();
            if (currentChunkMetadata != null
                || (chunkMetadataList != null && chunkMetadataList.hasNext())) {
              if (currentChunkMetadata == null) {
                currentChunkMetadata = chunkMetadataList.next();
                closePendingSubsetBoundaryChunk();
                if (timeChunk != null) {
                  timeChunk.close();
                  timeChunk = null;
                }
                offset = 0;
              }
              if (isTimeDeletedByMods(
                  currentChunkMetadata.getStartTime(), currentChunkMetadata.getEndTime())) {
                currentChunkMetadata = null;
                break;
              }
              initChunkReader(currentChunkMetadata);
              state = State.INIT_DATA;
              break;
            }
          case INIT_CHUNK_METADATA:
            if (pendingDeviceID != null
                || deviceMetaIterator != null && deviceMetaIterator.hasNext()) {
              if (pendingDeviceID == null) {
                pendingDeviceID = deviceMetaIterator.next().getLeft();
              }
              if (pendingAlignedChunkMetadataList == null) {
                pendingAlignedChunkMetadataList =
                    reader.getAlignedChunkMetadata(pendingDeviceID, false);
              }
              long size = 0;
              final Iterator<AbstractAlignedChunkMetadata> chunkMetadataIterator =
                  pendingAlignedChunkMetadataList.iterator();
              while (chunkMetadataIterator.hasNext()) {
                final AbstractAlignedChunkMetadata alignedChunkMetadata =
                    chunkMetadataIterator.next();
                if (alignedChunkMetadata == null) {
                  throw new PipeException(
                      DataNodePipeMessages.TABLE_MODEL_TSFILE_PARSING_DOES_NOT_SUPPORT);
                }

                // Reduce the number of times Chunks are read
                if (alignedChunkMetadata.getEndTime() < startTime
                    || alignedChunkMetadata.getStartTime() > endTime) {
                  chunkMetadataIterator.remove();
                  continue;
                }

                size +=
                    PipeMemoryWeightUtil.calculateAlignedChunkMetaBytesUsed(alignedChunkMetadata);
              }
              if (allocatedMemoryBlockForChunkMeta.getMemoryUsageInBytes() < size) {
                allocatedMemoryBlockForChunkMeta.forceResize(size);
              }

              deviceID = pendingDeviceID;
              encodedDeviceTags = encodeDeviceTags(deviceID, deviceIdSize);
              chunkMetadataList = pendingAlignedChunkMetadataList.iterator();
              pendingDeviceID = null;
              pendingAlignedChunkMetadataList = null;

              state = State.INIT_CHUNK_READER;
              break;
            }
          case INIT_DEVICE_META:
            if (filteredTableSchemaIterator != null && filteredTableSchemaIterator.hasNext()) {
              final Map.Entry<String, TableSchema> entry = filteredTableSchemaIterator.next();
              tableName = tabletStringInternPool.intern(entry.getKey());
              final TableSchema tableSchema = entry.getValue();
              // The table name has changed, set to false
              isSameTableName = false;

              final MetadataIndexNode tableRoot = fileMetadata.getTableMetadataIndexNode(tableName);
              deviceMetaIterator = metadataQuerier.deviceIterator(tableRoot, null);

              final int columnSchemaSize = tableSchema.getColumnSchemas().size();
              dataTypeList = new ArrayList<>(columnSchemaSize);
              columnTypes = new ArrayList<>(columnSchemaSize);
              measurementList = new ArrayList<>(columnSchemaSize);
              fieldSchemaList = new ArrayList<>(columnSchemaSize);

              for (int i = 0; i < columnSchemaSize; i++) {
                final IMeasurementSchema schema = tableSchema.getColumnSchemas().get(i);
                final ColumnCategory columnCategory = tableSchema.getColumnTypes().get(i);
                if (schema != null
                    && schema.getMeasurementName() != null
                    && !schema.getMeasurementName().isEmpty()) {
                  final String measurementName = internMeasurementName(schema);
                  if (ColumnCategory.TAG.equals(columnCategory)) {
                    if (schema.getType() != TSDataType.STRING) {
                      // The table model only accepts STRING tag columns (see
                      // TableHeaderSchemaValidator), and the device id encodes a tag as the string
                      // form of its value, so a column of another type cannot be restored here
                      throw new PipeException(
                          String.format(
                              DataNodePipeMessages
                                  .EXCEPTION_TAG_COLUMN_OF_TABLE_IS_OF_TYPE_BUT_A_TAG_COLUMN_CAN_ONLY_BE_OF_TYPE_STRING_166AB257,
                              measurementName,
                              tableName,
                              schema.getType()));
                    }
                    columnTypes.add(ColumnCategory.TAG);
                    measurementList.add(measurementName);
                    dataTypeList.add(schema.getType());
                  }
                  if (ColumnCategory.FIELD.equals(columnCategory)) {
                    fieldSchemaList.add(schema);
                  }
                }
              }
              deviceIdSize = dataTypeList.size();
              state = State.INIT_CHUNK_METADATA;
              break;
            }
            if (pendingTablet != null) {
              // The rows of the pending tablet were decoded before the lookahead ran out of memory
              // at the end of the file: hand the tablet out instead of dropping it
              return true;
            }
            close();
            return false;
        }
      }
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      // Memory pressure is not a failure of the parse: the pipe relieves it and retries the same
      // iterator, so the exception has to reach it with its type intact
      throw e;
    } catch (final Exception e) {
      throw new PipeException(e.getMessage(), e);
    }
  }

  private enum State {
    CHECK_DATA,
    INIT_DATA,
    INIT_CHUNK_READER,
    INIT_CHUNK_METADATA,
    INIT_DEVICE_META
  }

  @Override
  public Tablet next() {
    return buildNextTablet();
  }

  /**
   * Accounts for the memory of the tablet that the outer iterator buffers, and shrinks the block to
   * it once the tablet that this iterator built has been handed over (a size of 0 releases it).
   */
  void setBufferedTabletMemorySize(final long sizeInBytes) {
    bufferedTabletMemorySize = Math.max(0L, sizeInBytes);
    if (closed) {
      return;
    }
    // The tablet under lookahead is still owned by this iterator. Keeping it in the lower bound
    // stops an OOM retry from shrinking the block and losing its accounting.
    final long required = bufferedTabletMemorySize + pendingTabletMemorySize;
    if (allocatedMemoryBlockForTablet.getMemoryUsageInBytes() > required) {
      allocatedMemoryBlockForTablet.forceResize(required);
    }
  }

  public long getSubsetCount() {
    return subsetCount;
  }

  public long getPageCount() {
    return pageCount;
  }

  public long getChunkCount() {
    return chunkCount;
  }

  public int getMaxSubsetColumns() {
    return maxSubsetColumns;
  }

  public long getMaxSubsetChunkMemory() {
    return maxSubsetChunkMemory;
  }

  public long getMaxSubsetPageMemory() {
    return maxSubsetPageMemory;
  }

  public int getMaxSubsetTablets() {
    return maxSubsetTablets;
  }

  /**
   * @return the time that the last tablet of {@link #next()} took to be produced, in nanoseconds
   */
  public long getLastTabletBuildTimeNanos() {
    return lastTabletBuildTimeNanos;
  }

  private Tablet buildNextTablet() {
    final long buildStartTimeNanos = System.nanoTime();
    try {
      return buildNextTabletInternal();
    } finally {
      lastTabletBuildTimeNanos = System.nanoTime() - buildStartTimeNanos;
    }
  }

  private Tablet buildNextTabletInternal() {
    Tablet tablet = pendingTablet;
    Binary[] tabletDeviceTags = pendingTabletDeviceTags;
    // The estimate below is only computed together with a new tablet: a tablet that is resumed
    // after memory pressure already holds its rows, so comparing it against the default 0 estimate
    // would report a bogus diagnostic on every retry
    final boolean resumedFromPendingTablet = tablet != null;
    int estimatedRowCount = 0;
    int estimatedSize = 0;
    while (hasNext() && (tablet == null || (isSameTableName && isSameDeviceID))) {
      if (tablet == null) {
        // Record the name of the table when the tablet is started. Different table data cannot be
        // in the same tablet.
        isSameTableName = true;
        isSameDeviceID = true;

        // Calculate row count and memory size of the tablet based on the page being decoded
        final Pair<Integer, Integer> rowCountAndMemorySize =
            PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
                dataTypeList,
                deviceIdSize,
                directReader.binaryValueBytes(),
                directReader.pageRowCount(),
                directReader.remainingRows());
        estimatedRowCount = rowCountAndMemorySize.getLeft();
        estimatedSize = rowCountAndMemorySize.getRight();
        final long requiredTabletMemory = bufferedTabletMemorySize + estimatedSize;
        if (allocatedMemoryBlockForTablet.getMemoryUsageInBytes() < requiredTabletMemory) {
          allocatedMemoryBlockForTablet.forceResize(requiredTabletMemory);
        }

        tablet =
            new Tablet(
                tableName,
                new ArrayList<>(measurementList),
                new ArrayList<>(dataTypeList),
                new ArrayList<>(columnTypes),
                rowCountAndMemorySize.getLeft());
        tabletDeviceTags = encodedDeviceTags;
        // From here on the rows of the pages that have been decoded are in the tablet, so it has to
        // survive an out of memory of the page or chunk group that the next iteration loads
        pendingTablet = tablet;
        pendingTabletDeviceTags = tabletDeviceTags;
        pendingTabletMemorySize = PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet);
        ++currentSubsetTablets;
        maxSubsetTablets = Math.max(maxSubsetTablets, currentSubsetTablets);
      }

      final int capacity = tablet.getMaxRowNumber() - tablet.getRowSize();
      if (capacity <= 0) {
        // The tablet is full, the remaining rows of the page go to the next one
        break;
      }

      // The rows of the page are decoded column by column straight into the arrays of the tablet
      if (directReader == null) {
        // The file is exhausted, so the rows that the tablet already holds are handed out
        break;
      }
      directReader.fillTablet(tablet, capacity);
    }

    if (tablet == null) {
      tablet = new Tablet(tableName, measurementList, dataTypeList, columnTypes, 0);
    } else if (!resumedFromPendingTablet) {
      checkTabletEstimate(tablet, estimatedRowCount, estimatedSize);
    }

    if (tablet.getRowSize() > 0) {
      fillEncodedDeviceTags(tablet, tabletDeviceTags, tablet.getRowSize());
    }
    PipeTabletUtils.compactBitMaps(tablet);
    pendingTablet = null;
    pendingTabletDeviceTags = null;
    pendingTabletMemorySize = 0L;
    return tablet;
  }

  /**
   * Compares the page based estimate of the tablet with the tablet that was actually filled, so
   * that an estimate which splits the tablets too eagerly, or which under-reserves the memory, can
   * be observed. The actual size is only computed when the debug log is enabled.
   */
  private void checkTabletEstimate(
      final Tablet tablet, final int estimatedRowCount, final int estimatedSize) {
    if (!LOGGER.isDebugEnabled()) {
      return;
    }
    final long actualSize = PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet);
    if (tablet.getRowSize() * 2 < estimatedRowCount || actualSize > estimatedSize) {
      LOGGER.debug(
          DataNodePipeMessages
              .LOG_TABLET_OF_TABLE_ARG_ESTIMATED_ARG_ROWS_ARG_BYTES_FILLED_ARG_ROWS_ARG_BYTES_B6C86C00,
          tableName,
          estimatedRowCount,
          estimatedSize,
          tablet.getRowSize(),
          actualSize);
    }
  }

  private boolean loadNextPage() throws IOException {
    pageMemoryReserved = false;
    if (!directReader.loadNextPage()) {
      return false;
    }
    ++pageCount;
    reserveCurrentPageMemory();
    return true;
  }

  /**
   * Reserves the memory of the decoded pages. The pages are decoded before the block is resized, so
   * the retry that finds rows without having reserved them (the resize itself ran out of memory)
   * reserves them here instead of exposing rows that are not accounted.
   */
  private void reserveCurrentPageMemory() {
    final long size = directReader.currentPageRamBytes();
    if (allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() < size) {
      allocatedMemoryBlockForBatchData.forceResize(size);
    }
    pageMemoryReserved = true;
  }

  private void initChunkReader(final AbstractAlignedChunkMetadata alignedChunkMetadata)
      throws IOException {
    if (Objects.isNull(timeChunk)) {
      final Chunk loadedTimeChunk =
          reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
      final long loadedTimeChunkSize =
          PipeMemoryWeightUtil.calculateChunkRamBytesUsed(loadedTimeChunk);
      try {
        if (allocatedMemoryBlockForChunk.getMemoryUsageInBytes() < loadedTimeChunkSize) {
          allocatedMemoryBlockForChunk.forceResize(loadedTimeChunkSize);
        }
      } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
        // The chunk is not assigned yet, so the failing attempt releases it instead of leaving it
        // for the retry, which would then skip its reservation
        loadedTimeChunk.close();
        throw e;
      }
      timeChunk = loadedTimeChunk;
      timeChunkSize = loadedTimeChunkSize;
      ++chunkCount;
    }
    timeChunk.getData().rewind();
    long size = timeChunkSize;

    final int fieldSchemaSize = fieldSchemaList.size();
    final List<Chunk> valueChunkList = new ArrayList<>(fieldSchemaSize);
    final Map<String, IChunkMetadata> valueChunkMetadataMap =
        new HashMap<>((int) (fieldSchemaSize / 0.75f) + 1);
    for (final IChunkMetadata metadata : alignedChunkMetadata.getValueChunkMetadataList()) {
      if (metadata != null
          && !isFieldDeletedByMods(
              metadata.getMeasurementUid(),
              alignedChunkMetadata.getStartTime(),
              alignedChunkMetadata.getEndTime())) {
        // Keep the first metadata entry to preserve the former merge-function behavior.
        valueChunkMetadataMap.putIfAbsent(metadata.getMeasurementUid(), metadata);
      }
    }

    // To ensure that the Tablet has the same alignedChunk column as the current one,
    // you need to create a new Tablet to fill in the data.
    isSameDeviceID = false;

    // Need to ensure that columnTypes recreates an array
    final List<ColumnCategory> categories = new ArrayList<>(deviceIdSize + fieldSchemaSize);
    for (int i = 0; i < deviceIdSize; i++) {
      categories.add(ColumnCategory.TAG);
    }
    columnTypes = categories;

    // Clean up the remaining non-DeviceID column information
    measurementList.subList(deviceIdSize, measurementList.size()).clear();
    dataTypeList.subList(deviceIdSize, dataTypeList.size()).clear();

    final int initialOffset = offset;
    boolean hasSelectedField = fieldSchemaList.isEmpty();
    boolean hasSelectedNonNullChunk = false;
    // The columns of the chunk group are merged up to the reader chunk budget of the pipe. The
    // budget
    // is compared with the chunks and with the pages they decode to, not with the usage of the
    // memory block: the block starts empty and only grows, so its usage would be fixed by the first
    // column of the subset and every following column would be cut off, which splits a wide table
    // into one-column tablets.
    final long maxReaderChunkSize =
        Math.max(0L, PipeConfig.getInstance().getPipeMaxReaderChunkSize());
    // The decoded time page is held next to the value pages, so it is part of the page budget
    long estimatedPageBytes = ChunkDirectTabletReader.estimateTimePageBytes(timeChunk);
    try {
      for (; offset < fieldSchemaList.size(); ++offset) {
        final IMeasurementSchema schema = fieldSchemaList.get(offset);
        final String measurementName = internMeasurementName(schema);
        if (isFieldDeletedByMods(
            measurementName,
            alignedChunkMetadata.getStartTime(),
            alignedChunkMetadata.getEndTime())) {
          continue;
        }

        final IChunkMetadata metadata = valueChunkMetadataMap.get(measurementName);
        if (metadata == null) {
          // The column has no chunk in this TsFile, so every cell of it would be null. It is left
          // out of the tablet instead of being carried as an all-null column: the receiver has
          // nothing to insert for it, and skipping it costs neither a column of the tablet nor a
          // pass over the rows that marks those cells null.
          continue;
        }

        final Chunk chunk;
        if (pendingSubsetBoundaryChunk != null && pendingSubsetBoundaryOffset == offset) {
          chunk = pendingSubsetBoundaryChunk;
          pendingSubsetBoundaryChunk = null;
          pendingSubsetBoundaryOffset = -1;
        } else {
          closePendingSubsetBoundaryChunk();
          chunk = reader.readMemChunk((ChunkMetadata) metadata);
          ++chunkCount;
        }
        final long chunkBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(chunk);
        final long pageBytes = ChunkDirectTabletReader.estimatePageBytes(chunk);
        if (hasSelectedNonNullChunk
            && isOverReaderChunkSize(
                size + chunkBytes, estimatedPageBytes + pageBytes, maxReaderChunkSize)) {
          // The subset is full: the column is left to the next subset of the same chunk group. Its
          // chunk is already in memory, so it is kept for that subset when the block can hold it
          // within the budget of the pipe, instead of being read from the file again at every
          // subset boundary.
          if ((maxReaderChunkSize <= 0 || size + chunkBytes <= maxReaderChunkSize)
              && reserveChunkMemory(size + chunkBytes, true)) {
            closePendingSubsetBoundaryChunk();
            pendingSubsetBoundaryChunk = chunk;
            pendingSubsetBoundaryOffset = offset;
          } else {
            chunk.close();
          }
          break;
        }
        final boolean reserved;
        try {
          reserved = reserveChunkMemory(size + chunkBytes, hasSelectedNonNullChunk);
        } catch (final PipeRuntimeOutOfMemoryCriticalException
            | LoadRuntimeOutOfMemoryException e) {
          // The reservation of the first column of a subset rethrows instead of degrading: the
          // chunk that was just read for this column is not in valueChunkList yet, so it has to be
          // closed here, otherwise every retry of the same column abandons one chunk while the pipe
          // is already under memory pressure
          chunk.close();
          throw e;
        }
        if (!reserved) {
          // The pipe is out of memory: flush the selected subset and retry this column later
          chunk.close();
          break;
        }
        valueChunkList.add(chunk);
        size += chunkBytes;
        estimatedPageBytes += pageBytes;
        hasSelectedNonNullChunk = true;
        columnTypes.add(ColumnCategory.FIELD);
        measurementList.add(measurementName);
        dataTypeList.add(schema.getType());
        hasSelectedField = true;
      }
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      closePendingSubsetBoundaryChunk();
      closeChunks(valueChunkList);
      // The current field subset has not been published to a chunk reader yet. Restart that subset
      // from the same offset after memory pressure is relieved. Remove fields appended before the
      // failed reservation as well; otherwise the retry would expose duplicate columns in the
      // tablet schema.
      columnTypes.subList(deviceIdSize, columnTypes.size()).clear();
      measurementList.subList(deviceIdSize, measurementList.size()).clear();
      dataTypeList.subList(deviceIdSize, dataTypeList.size()).clear();
      offset = initialOffset;
      throw e;
    } catch (IOException | RuntimeException | Error failure) {
      closePendingSubsetBoundaryChunk();
      closeChunks(valueChunkList);
      throw failure;
    }

    if (!hasSelectedField && (initialOffset > 0 || offset < fieldSchemaList.size())) {
      // The subset has no surviving field. A later subset must not emit the tag-only rows again;
      // only the first subset of a chunk group that has no field at all does that.
      this.directReader = null;
      if (offset >= fieldSchemaList.size()) {
        currentChunkMetadata = null;
      }
      return;
    }

    Chunk retainedTimeChunk = null;
    try {
      retainedTimeChunk =
          new Chunk(
              timeChunk.getHeader(),
              timeChunk.getData().duplicate(),
              timeChunk.getDeleteIntervalList(),
              timeChunk.getChunkStatistic(),
              timeChunk.getEncryptParam());
      if (hasMods) {
        this.modsInfoList =
            ModsOperationUtil.initializeMeasurementMods(
                deviceID,
                measurementList.subList(deviceIdSize, measurementList.size()),
                modifications,
                true);
        // The rows deleted as a whole are not emitted, matching the rows a query returns
        this.timeModsInfo = ModsOperationUtil.initializeTimeMods(deviceID, modifications, true);
      } else {
        // Without modifications the reader never looks at them, so no path is built per column
        this.modsInfoList = Collections.emptyList();
        this.timeModsInfo = new ModsOperationUtil.ModsInfo(Collections.emptyList(), 0);
      }
      // The reader prunes the pages that do not overlap the time range before decompressing them,
      // and decodes the pages that are kept straight into the tablet arrays
      this.directReader =
          new ChunkDirectTabletReader(
              retainedTimeChunk,
              valueChunkList,
              new ArrayList<>(dataTypeList.subList(deviceIdSize, dataTypeList.size())),
              deviceIdSize,
              startTime,
              endTime,
              hasMods,
              modsInfoList,
              timeModsInfo,
              ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS,
              false);
      ++subsetCount;
      currentSubsetTablets = 0;
      maxSubsetColumns = Math.max(maxSubsetColumns, valueChunkList.size());
      maxSubsetChunkMemory = Math.max(maxSubsetChunkMemory, size);
      maxSubsetPageMemory = Math.max(maxSubsetPageMemory, estimatedPageBytes);
      if (offset >= fieldSchemaList.size()) {
        currentChunkMetadata = null;
      }
    } catch (final RuntimeException | Error failure) {
      // The subset is not owned by a reader yet: a column type that a tablet cannot hold, or a
      // failure while the modifications are prepared, must not abandon the chunk buffers that the
      // subset reserved, including the view of the time chunk
      if (retainedTimeChunk != null) {
        retainedTimeChunk.close();
      }
      closeChunks(valueChunkList);
      throw failure;
    }
  }

  /**
   * Whether the column subset has reached the reader chunk budget of the pipe. A non-positive
   * budget means no limit.
   */
  private static boolean isOverReaderChunkSize(
      final long chunkBytes, final long pageBytes, final long maxReaderChunkSize) {
    return maxReaderChunkSize > 0
        && (chunkBytes > maxReaderChunkSize || pageBytes > maxReaderChunkSize);
  }

  /**
   * Reserves the memory of the chunks selected so far. The block grows in powers of two and never
   * past the reader chunk budget, so that a wide table does not resize the block once per column.
   *
   * @return {@code false} when the pipe is out of memory and a subset is already selected, in which
   *     case the subset has to be flushed before the current column is retried
   */
  private boolean reserveChunkMemory(final long requiredSize, final boolean hasSelectedChunk) {
    final long currentSize = allocatedMemoryBlockForChunk.getMemoryUsageInBytes();
    if (currentSize >= requiredSize) {
      return true;
    }
    final long nextSize = nextReservationSize(requiredSize, currentSize);
    try {
      allocatedMemoryBlockForChunk.forceResize(nextSize);
      return true;
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      if (nextSize > requiredSize) {
        // Doubling is only an optimization: the exact size may still fit when twice of it does not
        try {
          allocatedMemoryBlockForChunk.forceResize(requiredSize);
          return true;
        } catch (final PipeRuntimeOutOfMemoryCriticalException
            | LoadRuntimeOutOfMemoryException ignored) {
          // fall through to the handling of the original failure
        }
      }
      if (!hasSelectedChunk) {
        throw e;
      }
      return false;
    }
  }

  /** The next reservation of the chunk memory block: the required size, doubled if it is cheap. */
  private static long nextReservationSize(final long requiredSize, final long currentSize) {
    // A negative shift would wrap around, which would shrink the block instead of growing it
    final long doubled = currentSize > (Long.MAX_VALUE >> 1) ? Long.MAX_VALUE : currentSize << 1;
    final long budget = PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    // A non-positive budget means no limit, in which case the block still grows exponentially
    return Math.max(requiredSize, budget <= 0 ? doubled : Math.min(doubled, budget));
  }

  private static Binary[] encodeDeviceTags(final IDeviceID deviceID, final int deviceIdSize) {
    final Binary[] encoded = new Binary[deviceIdSize];
    if (deviceIdSize <= 0 || deviceID == null) {
      return encoded;
    }
    final Object[] segments = deviceID.getSegments();
    final int limit = Math.min(segments.length - 1, deviceIdSize);
    for (int col = 0; col < limit; ++col) {
      final Object segment = segments[col + 1];
      encoded[col] =
          segment == null ? null : new Binary(segment.toString(), TSFileConfig.STRING_CHARSET);
    }
    return encoded;
  }

  private static void fillEncodedDeviceTags(
      final Tablet tablet, final Binary[] encodedTags, final int rowCount) {
    if (rowCount <= 0 || encodedTags == null || encodedTags.length == 0) {
      return;
    }
    final Object[] tabletValues = tablet.getValues();
    BitMap[] bitMaps = tablet.getBitMaps();
    for (int col = 0; col < encodedTags.length; ++col) {
      final Binary[] values = (Binary[]) tabletValues[col];
      final Binary tagValue = encodedTags[col];
      if (tagValue == null) {
        Arrays.fill(values, 0, rowCount, Binary.EMPTY_VALUE);
        if (bitMaps == null) {
          bitMaps = new BitMap[tabletValues.length];
          tablet.setBitMaps(bitMaps);
        }
        if (bitMaps[col] == null) {
          bitMaps[col] = new BitMap(tablet.getMaxRowNumber());
        }
        bitMaps[col].markRange(0, rowCount);
      } else {
        Arrays.fill(values, 0, rowCount, tagValue);
      }
    }
  }

  private void closePendingSubsetBoundaryChunk() {
    if (pendingSubsetBoundaryChunk != null) {
      pendingSubsetBoundaryChunk.close();
      pendingSubsetBoundaryChunk = null;
      pendingSubsetBoundaryOffset = -1;
    }
  }

  private static void closeChunks(final List<Chunk> chunks) {
    for (final Chunk chunk : chunks) {
      if (chunk != null) {
        chunk.close();
      }
    }
  }

  private void closeDirectReader() {
    final ChunkDirectTabletReader previous = directReader;
    directReader = null;
    pageMemoryReserved = false;
    if (previous != null) {
      previous.close();
    }
    final long limit = PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    if (limit > 0 && allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() > limit) {
      allocatedMemoryBlockForBatchData.forceResize(0);
    }
  }

  @Override
  public void close() {
    closed = true;
    pendingTablet = null;
    pendingTabletDeviceTags = null;
    pendingTabletMemorySize = 0L;
    currentChunkMetadata = null;
    chunkMetadataList = null;
    pendingAlignedChunkMetadataList = null;
    pendingDeviceID = null;
    deviceMetaIterator = null;
    offset = 0;
    closePendingSubsetBoundaryChunk();
    try {
      closeDirectReader();
    } finally {
      if (timeChunk != null) {
        timeChunk.close();
        timeChunk = null;
      }
    }
  }

  private boolean isFieldDeletedByMods(
      final String measurementID, final long startTime, final long endTime) {
    return !modifications.isEmpty()
        && ModsOperationUtil.isAllDeletedByMods(
            deviceID, measurementID, startTime, endTime, modifications, true);
  }

  private boolean isTimeDeletedByMods(final long startTime, final long endTime) {
    return hasMods
        && ModsOperationUtil.isAllDeletedByTimeMods(
            deviceID, startTime, endTime, modifications, true);
  }

  private String internMeasurementName(final IMeasurementSchema schema) {
    if (schema instanceof MeasurementSchema) {
      tabletStringInternPool.intern((MeasurementSchema) schema);
    }
    return tabletStringInternPool.intern(schema.getMeasurementName());
  }
}
