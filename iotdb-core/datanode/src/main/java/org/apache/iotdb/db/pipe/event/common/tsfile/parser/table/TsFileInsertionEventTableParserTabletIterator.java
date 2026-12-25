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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.PageIo;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.TabletColumnUtils;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.MetadataIndexNode;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.TsFileMetadata;
import org.apache.tsfile.file.metadata.statistics.LongStatistics;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.controller.IMetadataQuerier;
import org.apache.tsfile.read.controller.MetadataQuerierByFileImpl;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Streams the tablets of a table-model TsFile. It drives the table/device/chunk traversal and
 * delegates page decoding to {@link ChunkDirectTabletReader}.
 *
 * <p>Compared with the tree Scan parser, the traversal is driven by table/device metadata and emits
 * tag columns; the row retention is {@code KEEP_ALL_NULL_ROWS} because table rows may be sparse.
 * The tree parser filters by a {@code PatternTree} and emits single-column tablets for non-aligned
 * series. The physical chunk-group scan, page decoding, deletion/modification handling and memory
 * accounting are the shared pieces under {@code parser.util}.
 */
public class TsFileInsertionEventTableParserTabletIterator
    implements Iterator<Tablet>, AutoCloseable {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventTableParserTabletIterator.class);

  private final long startTime;
  private final long endTime;

  // Used to read or record TSFileMeta tools or meta information
  private final TsFileSequenceReader reader;
  private final TsFileSequenceReader metadataReader;
  private final IMetadataQuerier metadataQuerier;
  private final TsFileMetadata fileMetadata;
  private final List<Map.Entry<String, TableSchema>> filteredTableSchemaList;
  private final Map<String, TableSchema> tableSchemas = new HashMap<>();
  private List<ChunkStat> chunkStats;
  private boolean chunkStatsBuilt;
  private long chunkStatsRetainedBytes;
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

  private final boolean hasMods;
  private final long chunkBaseline;
  private final long metadataBaseline;
  private final Map<String, ModsOperationUtil.ModsInfo> deviceFieldMods = new HashMap<>();

  // The chunk group currently being parsed. It is scanned from the data region in physical file
  // order, so the parser never keeps more than one group of metadata in memory.
  private AbstractAlignedChunkMetadata currentChunkMetadata;
  // Headers of the one chunk group being scanned. Bodies are read lazily after memory admission.
  private final Map<Long, ChunkHeader> currentGroupHeaders = new HashMap<>();
  private boolean fileFinished;
  private boolean streamingStartInitialized;
  private Binary[] encodedDeviceTags;
  private Chunk timeChunk;
  private long timeChunkSize;
  private long timePageBytes;

  private record Field(int logicalIndex, IChunkMetadata metadata) {}

  /** Compact value-chunk statistics used only to prune fields for a bounded time range. */
  private record ChunkStat(long offset, long startTime, long endTime, int count) {}

  private static final long CHUNK_STAT_RETAINED_BYTES =
      RamUsageEstimator.shallowSizeOfInstance(ChunkStat.class)
          + RamUsageEstimator.NUM_BYTES_OBJECT_REF;

  private List<Field> fields;

  private record SelectedField(Field field, Chunk chunk) {}

  private int offset;

  // Set by close(), so that a poll after the parser is closed returns false instead of reading
  // through the closed reader
  private boolean closed;
  private RuntimeException structureCorruptionFailure;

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
  private long pendingBoundaryChunkBytes;
  private long pendingBoundaryPageBytes;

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
    this(
        tsFileSequenceReader,
        tsFileSequenceReader,
        predicate,
        allocatedMemoryBlockForTablet,
        allocatedMemoryBlockForBatchData,
        allocatedMemoryBlockForChunk,
        allocatedMemoryBlockForChunkMeta,
        allocatedMemoryBlockForTableSchema,
        modifications,
        startTime,
        endTime);
  }

  public TsFileInsertionEventTableParserTabletIterator(
      final TsFileSequenceReader dataReader,
      final TsFileSequenceReader metadataReader,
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
    this.reader = dataReader;
    this.metadataReader = metadataReader;
    this.metadataQuerier = new MetadataQuerierByFileImpl(metadataReader);
    fileMetadata = this.metadataQuerier.getWholeFileMetadata();
    filteredTableSchemaList = new ArrayList<>(fileMetadata.getTableSchemaMap().size());
    for (final Map.Entry<String, TableSchema> entry : fileMetadata.getTableSchemaMap().entrySet()) {
      if (predicate.test(entry)) {
        filteredTableSchemaList.add(entry);
        tableSchemas.put(entry.getKey(), entry.getValue());
      }
    }

    this.allocatedMemoryBlockForTablet = allocatedMemoryBlockForTablet;
    this.allocatedMemoryBlockForBatchData = allocatedMemoryBlockForBatchData;
    this.allocatedMemoryBlockForChunk = allocatedMemoryBlockForChunk;
    this.allocatedMemoryBlockForChunkMeta = allocatedMemoryBlockForChunkMeta;
    this.allocatedMemoryBlockForTableSchema = allocatedMemoryBlockForTableSchema;
    chunkBaseline = allocatedMemoryBlockForChunk.getMemoryUsageInBytes();
    metadataBaseline = allocatedMemoryBlockForChunkMeta.getMemoryUsageInBytes();

    long tableSchemaSize =
        fileMetadata.getBloomFilter() == null
            ? 0
            : fileMetadata.getBloomFilter().getRetainedSizeInBytes();
    for (Map.Entry<String, TableSchema> tableSchemaEntry : filteredTableSchemaList) {
      tableSchemaSize +=
          tableSchemaEntry.getKey().length()
              + PipeMemoryWeightUtil.calculateTableSchemaBytesUsed(tableSchemaEntry.getValue());
    }
    if (tableSchemaSize > allocatedMemoryBlockForTableSchema.getMemoryUsageInBytes()) {
      this.allocatedMemoryBlockForTableSchema.forceResize(tableSchemaSize);
    }
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    while (true) {
      try {
        if (advancePage()) {
          return true;
        }
        // Hand off the finished tablet before reserving another subset or changing its schema.
        if (pendingTablet != null) {
          return true;
        }
        if (advanceSubset() || advanceChunkGroup()) {
          continue;
        }
        final RuntimeException failure = structureCorruptionFailure;
        close();
        if (failure != null) {
          throw failure;
        }
        return false;
      } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
        // Memory pressure is not a failure of the parse: the pipe relieves it and retries the same
        // iterator, so the exception has to reach it with its type intact
        throw e;
      } catch (final Exception e) {
        if ((timeChunk != null || currentChunkMetadata != null)
            && TsFileStructureCorruptionUtils.isStructureCorruption(e)) {
          if (structureCorruptionFailure == null) {
            structureCorruptionFailure = new PipeException(e.getMessage(), e);
          }
          currentChunkMetadata = null;
          closeDirectReader();
          releaseChunkGroup();
          if (pendingTablet != null) {
            return true;
          }
          continue;
        }
        throw new PipeException(e.getMessage(), e);
      }
    }
  }

  private boolean advancePage() throws IOException {
    if (directReader == null) {
      return false;
    }
    if (directReader.hasCurrentRow()) {
      if (!pageMemoryReserved) {
        reserveCurrentPageMemory();
      }
      return true;
    }
    if (loadNextPage()) {
      return true;
    }
    closeDirectReader();
    if (currentChunkMetadata == null) {
      releaseChunkGroup();
    } else {
      shrinkTo(
          allocatedMemoryBlockForChunk,
          Math.max(chunkBaseline, timeChunkSize + pendingBoundaryChunkBytes));
    }
    return false;
  }

  private boolean advanceSubset() throws IOException {
    if (currentChunkMetadata == null) {
      return false;
    }
    initChunkReader(currentChunkMetadata);
    return true;
  }

  private boolean advanceChunkGroup() throws IOException {
    while (!fileFinished) {
      final AbstractAlignedChunkMetadata group = readNextGroupHeaders();
      if (group == null) {
        return false;
      }
      currentChunkMetadata = group;
      return true;
    }
    return false;
  }

  /**
   * Builds a compact offset-to-statistics index used by the bounded-time-range field pruning. A
   * full-range parse skips this metadata scan entirely.
   */
  private void ensureChunkStatsBuilt() throws IOException {
    if (chunkStatsBuilt) {
      return;
    }
    if (startTime == Long.MIN_VALUE && endTime == Long.MAX_VALUE && !hasMods) {
      chunkStats = Collections.emptyList();
      chunkStatsBuilt = true;
      return;
    }
    final ArrayList<ChunkStat> stats = new ArrayList<>();
    for (final Map.Entry<String, TableSchema> entry : filteredTableSchemaList) {
      final String table = entry.getKey();
      final MetadataIndexNode tableRoot = fileMetadata.getTableMetadataIndexNode(table);
      final Iterator<Pair<IDeviceID, MetadataIndexNode>> devices =
          metadataQuerier.deviceIterator(tableRoot, null);
      while (devices.hasNext()) {
        final IDeviceID device = devices.next().getLeft();
        for (final AbstractAlignedChunkMetadata group :
            metadataReader.getAlignedChunkMetadata(device, false)) {
          if (group == null) {
            continue;
          }
          final IChunkMetadata time = group.getTimeChunkMetadata();
          if (time != null && time.getStatistics() != null) {
            final Statistics<?> statistics = time.getStatistics();
            stats.add(
                new ChunkStat(
                    time.getOffsetOfChunkHeader(),
                    statistics.getStartTime(),
                    statistics.getEndTime(),
                    statistics.getCount()));
          }
          for (final IChunkMetadata value : group.getValueChunkMetadataList()) {
            if (value != null && value.getStatistics() != null) {
              final Statistics<?> statistics = value.getStatistics();
              stats.add(
                  new ChunkStat(
                      value.getOffsetOfChunkHeader(),
                      statistics.getStartTime(),
                      statistics.getEndTime(),
                      statistics.getCount()));
            }
          }
        }
        metadataReader.clearCachedDeviceMetadata();
      }
    }
    stats.sort(Comparator.comparingLong(ChunkStat::offset));
    stats.trimToSize();
    final long statsBytes = (long) stats.size() * CHUNK_STAT_RETAINED_BYTES;
    if (statsBytes > 0
        && allocatedMemoryBlockForChunkMeta.getMemoryUsageInBytes()
            < metadataBaseline + statsBytes) {
      allocatedMemoryBlockForChunkMeta.forceResize(metadataBaseline + statsBytes);
    }
    chunkStatsRetainedBytes = statsBytes;
    chunkStats = stats;
    chunkStatsBuilt = true;
  }

  /**
   * Scans the next selected chunk group in physical file order. The table name is taken from the
   * chunk group header's device ID and matched against the TableSchema map; the group's chunk
   * headers and bodies are read once and cached, then consumed by the existing subset/tablet
   * machinery. Only one group is retained at a time.
   */
  private AbstractAlignedChunkMetadata readNextGroupHeaders() throws IOException {
    ensureChunkStatsBuilt();
    if (!streamingStartInitialized) {
      streamingStartInitialized = true;
      reader.position(reader.getDataStartOffset());
    }
    while (!fileFinished) {
      final long markerOffset = reader.position();
      final byte marker = reader.readMarker();
      if (marker == MetaMarker.SEPARATOR) {
        fileFinished = true;
        return null;
      }
      if (marker == MetaMarker.OPERATION_INDEX_RANGE) {
        reader.readPlanIndex();
        continue;
      }
      if (marker != MetaMarker.CHUNK_GROUP_HEADER) {
        // The data region starts with chunk-group headers. Skip an unexpected chunk marker safely.
        if (isChunkHeaderMarker(marker)) {
          final ChunkHeader header = reader.readChunkHeader(marker);
          reader.position(reader.position() + header.getDataSize());
          continue;
        }
        MetaMarker.handleUnexpectedMarker(marker);
        continue;
      }

      final IDeviceID groupDeviceID = reader.readChunkGroupHeader().getDeviceID();
      final String groupTableName = tableName(groupDeviceID);
      final TableSchema groupTableSchema = tableSchemas.get(groupTableName);
      if (groupTableSchema == null) {
        skipCurrentGroupChunks();
        continue;
      }
      prepareTable(groupTableName, groupTableSchema);
      if (!groupDeviceID.equals(deviceID)) {
        prepareDevice(
            groupDeviceID,
            ModsOperationUtil.initializeTimeMods(groupDeviceID, modifications, true));
      }

      currentGroupHeaders.clear();
      ChunkMetadata timeMetadata = null;
      final List<IChunkMetadata> valueMetadataList = new ArrayList<>();
      boolean groupEnded = false;
      while (!groupEnded) {
        final long chunkHeaderOffset = reader.position();
        final byte chunkMarker = reader.readMarker();
        if (chunkMarker == MetaMarker.CHUNK_GROUP_HEADER) {
          // Replay the next group header for the next call.
          reader.position(chunkHeaderOffset);
          groupEnded = true;
          continue;
        }
        if (chunkMarker == MetaMarker.SEPARATOR) {
          reader.position(chunkHeaderOffset);
          fileFinished = true;
          groupEnded = true;
          continue;
        }
        if (chunkMarker == MetaMarker.OPERATION_INDEX_RANGE) {
          reader.readPlanIndex();
          continue;
        }
        if (!isChunkHeaderMarker(chunkMarker)) {
          MetaMarker.handleUnexpectedMarker(chunkMarker);
          continue;
        }
        final ChunkHeader header = reader.readChunkHeader(chunkMarker);
        currentGroupHeaders.put(chunkHeaderOffset, header);
        reader.position(reader.position() + header.getDataSize());
        if (isTimeChunkMarker(chunkMarker, header)) {
          if (timeMetadata == null) {
            final Statistics<?> timeStats = findChunkStats(chunkHeaderOffset, header.getDataType());
            if (timeStats != null
                    && (timeStats.getCount() <= 0
                        || timeStats.getEndTime() < startTime
                        || timeStats.getStartTime() > endTime)
                || (timeStats != null
                    && hasMods
                    && isTimeDeletedByMods(timeStats.getStartTime(), timeStats.getEndTime()))) {
              currentGroupHeaders.clear();
              skipCurrentGroupChunks();
              groupEnded = true;
              continue;
            }
            timeMetadata = syntheticChunkMetadata(chunkHeaderOffset, header, true);
          }
        } else {
          final ChunkMetadata valueMetadata =
              syntheticChunkMetadata(chunkHeaderOffset, header, false);
          if (valueMetadata != null && header.getDataSize() > 0) {
            valueMetadataList.add(valueMetadata);
          }
        }
      }

      if (timeMetadata == null) {
        currentGroupHeaders.clear();
        continue;
      }
      final AlignedChunkMetadata group = new AlignedChunkMetadata(timeMetadata, valueMetadataList);
      final long metadataBytes = PipeMemoryWeightUtil.calculateAlignedChunkMetaBytesUsed(group);
      try {
        final long requiredMetadataBytes =
            metadataBaseline + chunkStatsRetainedBytes + metadataBytes;
        if (allocatedMemoryBlockForChunkMeta.getMemoryUsageInBytes() < requiredMetadataBytes) {
          allocatedMemoryBlockForChunkMeta.forceResize(requiredMetadataBytes);
        }
      } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
        currentGroupHeaders.clear();
        fileFinished = false;
        reader.position(markerOffset);
        throw e;
      }
      return group;
    }
    return null;
  }

  private void skipCurrentGroupChunks() throws IOException {
    while (true) {
      final long markerOffset = reader.position();
      final byte marker = reader.readMarker();
      if (marker == MetaMarker.CHUNK_GROUP_HEADER) {
        reader.position(markerOffset);
        return;
      }
      if (marker == MetaMarker.SEPARATOR) {
        reader.position(markerOffset);
        fileFinished = true;
        return;
      }
      if (marker == MetaMarker.OPERATION_INDEX_RANGE) {
        reader.readPlanIndex();
        continue;
      }
      if (isChunkHeaderMarker(marker)) {
        final ChunkHeader header = reader.readChunkHeader(marker);
        reader.position(reader.position() + header.getDataSize());
        continue;
      }
      MetaMarker.handleUnexpectedMarker(marker);
    }
  }

  private ChunkMetadata syntheticChunkMetadata(
      final long offset, final ChunkHeader header, final boolean time) {
    if (time) {
      Statistics<?> statistics = findChunkStats(offset, header.getDataType());
      if (statistics == null) {
        final LongStatistics fallback = new LongStatistics();
        fallback.setCount(1);
        fallback.setStartTime(Long.MIN_VALUE);
        fallback.setEndTime(Long.MAX_VALUE);
        fallback.initializeStats(Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, 0);
        statistics = fallback;
      }
      return new ChunkMetadata(
          header.getMeasurementID(),
          header.getDataType(),
          header.getEncodingType(),
          header.getCompressionType(),
          offset,
          statistics);
    }
    final Statistics<?> cachedStats = findChunkStats(offset, header.getDataType());
    return new ChunkMetadata(
        header.getMeasurementID(),
        header.getDataType(),
        header.getEncodingType(),
        header.getCompressionType(),
        offset,
        cachedStats);
  }

  private Statistics<?> findChunkStats(final long offset, final TSDataType dataType) {
    if (chunkStats == null || chunkStats.isEmpty()) {
      return null;
    }
    int low = 0;
    int high = chunkStats.size();
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (chunkStats.get(middle).offset() < offset) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    if (low >= chunkStats.size() || chunkStats.get(low).offset() != offset) {
      return null;
    }
    final ChunkStat stat = chunkStats.get(low);
    final Statistics<?> statistics = Statistics.getStatsByType(dataType);
    statistics.setCount(stat.count());
    statistics.setStartTime(stat.startTime());
    statistics.setEndTime(stat.endTime());
    return statistics;
  }

  private static boolean isChunkHeaderMarker(final byte marker) {
    return marker == MetaMarker.CHUNK_HEADER
        || marker == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER
        || marker == MetaMarker.TIME_CHUNK_HEADER
        || marker == MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER
        || marker == MetaMarker.VALUE_CHUNK_HEADER
        || marker == MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER;
  }

  private static boolean isTimeChunkMarker(final byte marker, final ChunkHeader header) {
    return marker == MetaMarker.TIME_CHUNK_HEADER
        || marker == MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER
        || ((header.getChunkType() & TsFileConstant.TIME_COLUMN_MASK)
            == TsFileConstant.TIME_COLUMN_MASK);
  }

  private static String tableName(final IDeviceID deviceID) {
    final Object[] segments = deviceID.getSegments();
    return segments.length == 0 ? null : String.valueOf(segments[0]);
  }

  private void prepareTable(final String nextTableName, final TableSchema tableSchema) {
    if (nextTableName.equals(tableName)) {
      return;
    }
    tableName = tabletStringInternPool.intern(nextTableName);
    isSameTableName = false;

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
  }

  private void prepareDevice(
      final IDeviceID nextDeviceID, final ModsOperationUtil.ModsInfo nextTimeModsInfo) {
    if (nextDeviceID.equals(deviceID)) {
      return;
    }
    deviceFieldMods.clear();
    deviceID = nextDeviceID;
    timeModsInfo = nextTimeModsInfo;
    encodedDeviceTags = TabletColumnUtils.encodeDeviceTags(deviceID, deviceIdSize);
    isSameDeviceID = false;
  }

  private static void shrinkTo(
      final TsFileInsertionEventParserMemoryBlock block, final long bytes) {
    if (block.getMemoryUsageInBytes() > bytes) {
      block.forceResize(bytes);
    }
  }

  private void releaseDevice() {
    metadataReader.clearCachedDeviceMetadata();
    deviceFieldMods.clear();
    modsInfoList = null;
    timeModsInfo = null;
    encodedDeviceTags = null;
    deviceID = null;
    isSameDeviceID = false;
    shrinkTo(allocatedMemoryBlockForChunkMeta, metadataBaseline + chunkStatsRetainedBytes);
  }

  private void releaseChunkGroup() {
    closePendingSubsetBoundaryChunk();
    currentGroupHeaders.clear();
    fields = null;
    offset = 0;
    if (timeChunk != null) {
      timeChunk.close();
      timeChunk = null;
    }
    timeChunkSize = 0;
    timePageBytes = 0;
    shrinkTo(allocatedMemoryBlockForChunk, chunkBaseline);
  }

  @Override
  public Tablet next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    return buildNextTablet();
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
    while ((tablet == null || tablet.getRowSize() < tablet.getMaxRowNumber())
        && hasNext()
        && (tablet == null || (isSameTableName && isSameDeviceID))) {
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
        final long requiredTabletMemory = estimatedSize;
        if (allocatedMemoryBlockForTablet.getMemoryUsageInBytes() < requiredTabletMemory) {
          allocatedMemoryBlockForTablet.forceResize(requiredTabletMemory);
        }

        tablet =
            new Tablet(
                tableName,
                measurementList,
                dataTypeList,
                columnTypes,
                rowCountAndMemorySize.getLeft());
        tabletDeviceTags = encodedDeviceTags;
        // From here on the rows of the pages that have been decoded are in the tablet, so it has to
        // survive an out of memory of the page or chunk group that the next iteration loads
        pendingTablet = tablet;
        pendingTabletDeviceTags = tabletDeviceTags;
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
      TabletColumnUtils.fillEncodedDeviceTags(tablet, tabletDeviceTags, tablet.getRowSize());
    }
    PipeTabletUtils.compactBitMaps(tablet);
    pendingTablet = null;
    pendingTabletDeviceTags = null;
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
    if (!directReader.loadNextPage(this::reservePageBytes)) {
      return false;
    }
    ++pageCount;
    reserveCurrentPageMemory();
    return true;
  }

  private void reserveCurrentPageMemory() {
    reservePageBytes(directReader.currentPageRamBytes());
    pageMemoryReserved = true;
  }

  private void reservePageBytes(final long size) {
    if (allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() < size) {
      allocatedMemoryBlockForBatchData.forceResize(size);
    }
  }

  private List<Field> selectFields(final AbstractAlignedChunkMetadata group) {
    final Map<String, IChunkMetadata> byName = new HashMap<>();
    for (final IChunkMetadata metadata : group.getValueChunkMetadataList()) {
      if (metadata != null) {
        byName.putIfAbsent(metadata.getMeasurementUid(), metadata);
      }
    }
    final List<Field> result = new ArrayList<>();
    for (int i = 0; i < fieldSchemaList.size(); ++i) {
      final String name = fieldSchemaList.get(i).getMeasurementName();
      final IChunkMetadata metadata = byName.get(name);
      if (metadata == null) {
        continue;
      }
      final Statistics<?> stats = metadata.getStatistics();
      if (stats != null
          && (stats.getCount() == 0
              || stats.getEndTime() < startTime
              || stats.getStartTime() > endTime)) {
        continue;
      }
      if (!isFieldDeletedByMods(
          name,
          stats == null ? group.getStartTime() : stats.getStartTime(),
          stats == null ? group.getEndTime() : stats.getEndTime())) {
        result.add(new Field(i, metadata));
      }
    }
    result.sort(Comparator.comparingLong(field -> field.metadata().getOffsetOfChunkHeader()));
    return result;
  }

  /**
   * Reads only the chunk body after its header has been read from the data reader. Calling {@link
   * TsFileSequenceReader#readMemChunk(ChunkMetadata)} here would read and authenticate the header a
   * second time; keeping the header on the data reader also lets the data reader's buffer hold the
   * adjacent chunk body for the following read.
   */
  private ChunkHeader readCachedChunkHeader(final ChunkMetadata metadata) throws IOException {
    final ChunkHeader cached = currentGroupHeaders.get(metadata.getOffsetOfChunkHeader());
    return cached != null ? cached : reader.readChunkHeader(metadata.getOffsetOfChunkHeader());
  }

  private Chunk readChunkBody(final ChunkMetadata metadata, final ChunkHeader header)
      throws IOException {
    return new Chunk(
        header,
        reader.readChunk(
            metadata.getOffsetOfChunkHeader() + header.getSerializedSize(), header.getDataSize()),
        metadata.getDeleteIntervalList(),
        metadata.getStatistics(),
        reader.getEncryptParam());
  }

  private void initChunkReader(final AbstractAlignedChunkMetadata alignedChunkMetadata)
      throws IOException {
    if (Objects.isNull(timeChunk)) {
      final ChunkMetadata timeMetadata =
          (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata();
      final ChunkHeader timeHeader = readCachedChunkHeader(timeMetadata);
      final long timeReservation = chunkBaseline + timeHeader.getDataSize();
      if (allocatedMemoryBlockForChunk.getMemoryUsageInBytes() < timeReservation) {
        allocatedMemoryBlockForChunk.forceResize(timeReservation);
      }
      final Chunk loadedTimeChunk = readChunkBody(timeMetadata, timeHeader);
      ++chunkCount;
      if (!PageIo.hasPageInRange(loadedTimeChunk, startTime, endTime)) {
        loadedTimeChunk.close();
        currentChunkMetadata = null;
        return;
      }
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
      timePageBytes = ChunkDirectTabletReader.estimateTimePageBytes(timeChunk);
      fields = selectFields(alignedChunkMetadata);
    }
    timeChunk.getData().rewind();
    long size = timeChunkSize;
    final List<Chunk> valueChunkList = new ArrayList<>();
    final List<SelectedField> selected = new ArrayList<>();
    isSameDeviceID = false;

    final int initialOffset = offset;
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
    long estimatedPageBytes = timePageBytes;
    try {
      for (; offset < fields.size(); ++offset) {
        final Field field = fields.get(offset);
        final IChunkMetadata metadata = field.metadata();
        final Chunk chunk;
        final long chunkBytes;
        final long pageBytes;
        if (pendingSubsetBoundaryChunk != null && pendingSubsetBoundaryOffset == offset) {
          chunk = pendingSubsetBoundaryChunk;
          chunkBytes = pendingBoundaryChunkBytes;
          pageBytes = pendingBoundaryPageBytes;
          clearPendingBoundary();
        } else {
          closePendingSubsetBoundaryChunk();
          final ChunkMetadata chunkMetadata = (ChunkMetadata) metadata;
          final ChunkHeader valueHeader = readCachedChunkHeader(chunkMetadata);
          final long requiredBytes = size + valueHeader.getDataSize();
          final boolean reserved = reserveChunkMemory(requiredBytes, hasSelectedNonNullChunk);
          if (!reserved) {
            break;
          }
          chunk = readChunkBody(chunkMetadata, valueHeader);
          ++chunkCount;
          try {
            chunkBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(chunk);
            pageBytes = ChunkDirectTabletReader.estimatePageBytes(chunk);
          } catch (final RuntimeException | Error failure) {
            chunk.close();
            throw failure;
          }
        }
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
            pendingBoundaryChunkBytes = chunkBytes;
            pendingBoundaryPageBytes = pageBytes;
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
        selected.add(new SelectedField(field, chunk));
      }
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      closePendingSubsetBoundaryChunk();
      closeChunks(valueChunkList);
      offset = initialOffset;
      throw e;
    } catch (IOException | RuntimeException | Error failure) {
      closePendingSubsetBoundaryChunk();
      closeChunks(valueChunkList);
      throw failure;
    }

    // Publish fresh schema lists only once per subset. Previously returned tablets can retain them.
    measurementList = new ArrayList<>(measurementList.subList(0, deviceIdSize));
    dataTypeList = new ArrayList<>(dataTypeList.subList(0, deviceIdSize));
    columnTypes = new ArrayList<>(columnTypes.subList(0, deviceIdSize));
    selected.sort(Comparator.comparingInt(item -> item.field().logicalIndex()));
    for (int i = 0; i < selected.size(); ++i) {
      final SelectedField item = selected.get(i);
      final IMeasurementSchema schema = fieldSchemaList.get(item.field().logicalIndex());
      measurementList.add(internMeasurementName(schema));
      dataTypeList.add(schema.getType());
      columnTypes.add(ColumnCategory.FIELD);
      valueChunkList.set(i, item.chunk());
    }
    columnTypes = List.copyOf(columnTypes);
    measurementList = List.copyOf(measurementList);
    dataTypeList = List.copyOf(dataTypeList);
    // An empty selection still produces the time/tag rows, exactly once for this group.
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
        modsInfoList = new ArrayList<>(selected.size());
        for (int i = deviceIdSize; i < measurementList.size(); ++i) {
          modsInfoList.add(deviceFieldMods.get(measurementList.get(i)));
        }
      } else {
        modsInfoList = Collections.emptyList();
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
      if (offset >= fields.size()) {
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
      closePendingSubsetBoundaryChunk();
      offset = initialOffset;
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

  private void closePendingSubsetBoundaryChunk() {
    if (pendingSubsetBoundaryChunk != null) {
      pendingSubsetBoundaryChunk.close();
      clearPendingBoundary();
    }
  }

  private void clearPendingBoundary() {
    pendingSubsetBoundaryChunk = null;
    pendingSubsetBoundaryOffset = -1;
    pendingBoundaryChunkBytes = 0;
    pendingBoundaryPageBytes = 0;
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
    if (allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() > 0) {
      allocatedMemoryBlockForBatchData.forceResize(0);
    }
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    pendingTablet = null;
    pendingTabletDeviceTags = null;
    currentChunkMetadata = null;
    try {
      closeDirectReader();
    } finally {
      try {
        releaseChunkGroup();
      } finally {
        releaseDevice();
        shrinkTo(allocatedMemoryBlockForChunkMeta, metadataBaseline);
        chunkStatsRetainedBytes = 0;
        chunkStats = null;
      }
    }
  }

  private boolean isFieldDeletedByMods(
      final String measurementID, final long startTime, final long endTime) {
    if (!hasMods) {
      return false;
    }
    final ModsOperationUtil.ModsInfo info =
        deviceFieldMods.computeIfAbsent(
            measurementID,
            name ->
                ModsOperationUtil.initializeMeasurementMods(
                        deviceID, List.of(name), modifications, true)
                    .get(0));
    return coversRequestedRange(info, startTime, endTime);
  }

  private boolean isTimeDeletedByMods(final long startTime, final long endTime) {
    return hasMods && coversRequestedRange(timeModsInfo, startTime, endTime);
  }

  // ModsOperationUtil returns sorted, merged ranges. The reader consumes the same lists without
  // advancing their cursors, including when a time chunk is replayed for another subset.
  private boolean coversRequestedRange(
      final ModsOperationUtil.ModsInfo info, final long min, final long max) {
    final long from = Math.max(startTime, min);
    final long to = Math.min(endTime, max);
    if (from > to || info == null || info.getMods().isEmpty()) {
      return false;
    }
    final List<ModEntry> mods = info.getMods();
    int low = 0;
    int high = mods.size();
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (mods.get(middle).getTimeRange().getMax() < from) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    if (low >= mods.size()) {
      return false;
    }
    final ModEntry candidate = mods.get(low);
    return candidate.getTimeRange().getMin() <= from && candidate.getTimeRange().getMax() >= to;
  }

  private String internMeasurementName(final IMeasurementSchema schema) {
    if (schema instanceof MeasurementSchema) {
      tabletStringInternPool.intern((MeasurementSchema) schema);
    }
    return tabletStringInternPool.intern(schema.getMeasurementName());
  }
}
