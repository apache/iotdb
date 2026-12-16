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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.query;

import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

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
import java.util.stream.Collectors;

/** Reads the selected chunks of one aligned device directly into tablets. */
final class DirectAlignedQueryTabletIterator implements Iterator<Tablet>, AutoCloseable {

  private final TsFileSequenceReader reader;
  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final Map<String, Integer> fieldIndexes = new HashMap<>();
  private final List<IMeasurementSchema> schemas;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications;
  private final TsFileInsertionEventParserMemoryBlock metadataBlock;
  private final TsFileInsertionEventParserMemoryBlock chunkBlock;
  private final TsFileInsertionEventParserMemoryBlock pageBlock;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private List<AbstractAlignedChunkMetadata> chunkMetadataList;

  private int nextChunkMetadataIndex;
  private DirectQueryChunk[] pendingChunks;
  private ChunkDirectTabletReader currentReader;
  private boolean closed;
  private final TsFileInsertionEventQueryParser.QueryStatistics statistics;
  private int currentSubsetTablets;

  DirectAlignedQueryTabletIterator(
      final TsFileSequenceReader reader,
      final Map<String, TSDataType> measurementDataTypeMap,
      final IDeviceID deviceId,
      final List<String> measurements,
      final long startTime,
      final long endTime,
      final TsFileInsertionEventParserMemoryBlock metadataBlock,
      final TsFileInsertionEventParserMemoryBlock chunkBlock,
      final TsFileInsertionEventParserMemoryBlock pageBlock,
      final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final TabletStringInternPool tabletStringInternPool)
      throws IOException {
    this(
        reader,
        measurementDataTypeMap,
        deviceId,
        measurements,
        startTime,
        endTime,
        metadataBlock,
        chunkBlock,
        pageBlock,
        allocatedBlockForTablet,
        modifications,
        tabletStringInternPool,
        new TsFileInsertionEventQueryParser.QueryStatistics());
  }

  DirectAlignedQueryTabletIterator(
      final TsFileSequenceReader reader,
      final Map<String, TSDataType> measurementDataTypeMap,
      final IDeviceID deviceId,
      final List<String> measurements,
      final long startTime,
      final long endTime,
      final TsFileInsertionEventParserMemoryBlock metadataBlock,
      final TsFileInsertionEventParserMemoryBlock chunkBlock,
      final TsFileInsertionEventParserMemoryBlock pageBlock,
      final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final TabletStringInternPool tabletStringInternPool,
      final TsFileInsertionEventQueryParser.QueryStatistics statistics)
      throws IOException {
    this.reader = reader;
    this.deviceId = deviceId;
    this.deviceIdString = tabletStringInternPool.intern(deviceId.toString());
    this.measurements =
        measurements.stream()
            .filter(measurement -> measurement != null && !measurement.isEmpty())
            .map(tabletStringInternPool::intern)
            .sorted()
            .collect(Collectors.toList());
    this.schemas = new ArrayList<>(this.measurements.size());
    this.dataTypes = new ArrayList<>(this.measurements.size());
    for (final String measurement : this.measurements) {
      final TSDataType dataType = measurementDataTypeMap.get(deviceIdString + "." + measurement);
      fieldIndexes.put(measurement, schemas.size());
      schemas.add(new MeasurementSchema(measurement, dataType));
      dataTypes.add(dataType);
    }
    this.startTime = startTime;
    this.endTime = endTime;
    this.metadataBlock = metadataBlock;
    this.chunkBlock = chunkBlock;
    this.pageBlock = pageBlock;
    this.allocatedBlockForTablet = Objects.requireNonNull(allocatedBlockForTablet);
    this.modifications = modifications;
    this.statistics = statistics;
    final List<String> projection = new ArrayList<>(this.measurements.size() + 1);
    projection.addAll(this.measurements);
    projection.add("");
    final Map<String, TimeseriesMetadata> selected =
        reader.readTimeseriesMetadataForMeasurements(deviceId, projection, true);
    final TimeseriesMetadata time = selected.get("");
    final List<TimeseriesMetadata> values = new ArrayList<>(this.measurements.size());
    for (final String name : this.measurements) {
      final TimeseriesMetadata value = selected.get(name);
      if (value != null
          && value.getStatistics().getCount() > 0
          && value.getStatistics().getEndTime() >= startTime
          && value.getStatistics().getStartTime() <= endTime) {
        values.add(value);
      }
    }
    this.chunkMetadataList =
        time == null || values.isEmpty()
            ? new ArrayList<>()
            : new AlignedTimeSeriesMetadata(time, values).getChunkMetadataList();
    chunkMetadataList.removeIf(
        group ->
            group.getTimeChunkMetadata().getEndTime() < startTime
                || group.getTimeChunkMetadata().getStartTime() > endTime);
    long metadataBytes = 0;
    for (final AbstractAlignedChunkMetadata metadata : chunkMetadataList) {
      metadataBytes += PipeMemoryWeightUtil.calculateAlignedChunkMetaBytesUsed(metadata);
    }
    chunkMetadataList.sort(
        Comparator.comparingLong(
            metadata ->
                metadata == null || metadata.getTimeChunkMetadata() == null
                    ? Long.MAX_VALUE
                    : metadata.getTimeChunkMetadata().getOffsetOfChunkHeader()));
    metadataBlock.forceResize(metadataBytes);
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    try {
      while (true) {
        if (currentReader != null) {
          // Retry a failed reservation on the already decoded page before advancing the cursor.
          boolean hasRow = currentReader.hasCurrentRow();
          if (!hasRow && currentReader.hasNextPage()) {
            hasRow = currentReader.loadNextPage(pageBlock::forceResize);
            if (hasRow) {
              statistics.recordPage();
            }
          }
          if (hasRow) {
            final long bytes = currentReader.currentPageRamBytes();
            if (pageBlock.getMemoryUsageInBytes() != bytes) {
              pageBlock.forceResize(bytes);
            }
            return true;
          }
          closeCurrentReader();
        }
        if (nextChunkMetadataIndex >= chunkMetadataList.size()) {
          close();
          return false;
        }
        openNextReader();
      }
    } catch (final RuntimeException | Error failure) {
      if (!LoadTsFileDataTypeConverter.isMemoryPressureException(failure)) {
        close();
      }
      throw failure;
    } catch (final IOException e) {
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_CHECK_NEXT, e);
    }
  }

  @Override
  public Tablet next() {
    if (!hasNext()) {
      close();
      throw new NoSuchElementException();
    }
    Tablet tablet = null;
    try {
      while (true) {
        if (tablet == null) {
          final Pair<Integer, Integer> rowCountAndMemorySize =
              PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
                  dataTypes,
                  0,
                  currentReader.binaryValueBytes(),
                  currentReader.pageRowCount(),
                  currentReader.remainingRows());
          if (allocatedBlockForTablet.getMemoryUsageInBytes() < rowCountAndMemorySize.getRight()) {
            allocatedBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
          }
          tablet = new Tablet(deviceIdString, schemas, rowCountAndMemorySize.getLeft());
        }
        final int capacity = tablet.getMaxRowNumber() - tablet.getRowSize();
        if (capacity <= 0) {
          break;
        }
        currentReader.fillTablet(tablet, Math.min(capacity, currentReader.remainingRows()));
        // Do not look ahead here: advancing to the next chunk group may reserve memory and
        // throw a retryable OOM, which would discard the rows already decoded into tablet.
        if (tablet.getRowSize() >= tablet.getMaxRowNumber() || currentReader.remainingRows() <= 0) {
          break;
        }
      }
    } catch (final RuntimeException e) {
      if (LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
        throw e;
      }
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_BUILD_TABLET, e);
    }
    PipeTabletUtils.compactBitMaps(tablet);
    if (tablet.getRowSize() > 0) {
      ++currentSubsetTablets;
      statistics.recordSubsetTablets(currentSubsetTablets);
    }
    return tablet;
  }

  private void openNextReader() throws IOException {
    while (nextChunkMetadataIndex < chunkMetadataList.size()) {
      final AbstractAlignedChunkMetadata chunkMetadata =
          chunkMetadataList.get(nextChunkMetadataIndex);
      if (chunkMetadata == null
          || chunkMetadata.getTimeChunkMetadata() == null
          || chunkMetadata.getEndTime() < startTime
          || chunkMetadata.getStartTime() > endTime) {
        ++nextChunkMetadataIndex;
        continue;
      }

      if (pendingChunks == null) {
        // The time metadata can overlap even when none of the projected values do. Check
        // the selected fields before opening any header, including the shared time header.
        DirectQueryChunk[] chunks = null;
        for (final IChunkMetadata value : chunkMetadata.getValueChunkMetadataList()) {
          if (value == null
              || value.getStatistics().getCount() == 0
              || value.getEndTime() < startTime
              || value.getStartTime() > endTime) {
            continue;
          }
          final int field = fieldIndexes.getOrDefault(value.getMeasurementUid(), -1);
          if (field < 0) {
            continue;
          }
          if (chunks == null) {
            chunks = new DirectQueryChunk[measurements.size() + 1];
            chunks[0] =
                new DirectQueryChunk(reader, (ChunkMetadata) chunkMetadata.getTimeChunkMetadata());
          }
          if (chunks[field + 1] == null) {
            chunks[field + 1] = new DirectQueryChunk(reader, (ChunkMetadata) value);
          }
        }
        if (chunks == null) {
          ++nextChunkMetadataIndex;
          continue;
        }
        pendingChunks = chunks;
      }

      Chunk timeChunk = null;
      final List<Chunk> valueChunks =
          new ArrayList<>(Collections.nCopies(measurements.size(), null));
      try {
        long estimatedBytes = 0;
        for (final DirectQueryChunk chunk : pendingChunks) {
          if (chunk != null) {
            estimatedBytes += chunk.header().getDataSize();
          }
        }
        chunkBlock.forceResize(estimatedBytes);
        final DirectQueryChunk.Window[] windows =
            DirectQueryChunk.windows(reader, pendingChunks, startTime, endTime);
        timeChunk = pendingChunks[0].readBody(reader, windows == null ? null : windows[0]);
        final List<Integer> valueOrder = new ArrayList<>(measurements.size());
        for (int i = 1; i < pendingChunks.length; ++i) {
          if (pendingChunks[i] != null) {
            valueOrder.add(i);
          }
        }
        valueOrder.sort(
            Comparator.comparingLong(
                index -> pendingChunks[index].metadata().getOffsetOfChunkHeader()));
        for (final int index : valueOrder) {
          valueChunks.set(
              index - 1,
              pendingChunks[index].readBody(reader, windows == null ? null : windows[index]));
        }
        final boolean hasMods = modifications != null && !modifications.isEmpty();
        final List<ModsOperationUtil.ModsInfo> fieldModsInfos =
            hasMods
                ? ModsOperationUtil.initializeMeasurementMods(
                    deviceId, measurements, modifications, false)
                : Collections.emptyList();
        final ModsOperationUtil.ModsInfo timeModsInfo =
            hasMods
                ? ModsOperationUtil.initializeTimeMods(deviceId, modifications, false)
                : new ModsOperationUtil.ModsInfo(Collections.emptyList(), 0);
        long chunkBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
        for (final Chunk valueChunk : valueChunks) {
          chunkBytes += PipeMemoryWeightUtil.calculateChunkRamBytesUsed(valueChunk);
        }
        chunkBlock.forceResize(chunkBytes);
        currentReader =
            new ChunkDirectTabletReader(
                timeChunk,
                valueChunks,
                dataTypes,
                0,
                startTime,
                endTime,
                hasMods,
                fieldModsInfos,
                timeModsInfo,
                ChunkDirectTabletReader.RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL,
                false);
        int columns = 0;
        long pageBytes = ChunkDirectTabletReader.estimateTimePageBytes(timeChunk);
        for (final Chunk valueChunk : valueChunks) {
          if (valueChunk != null) {
            ++columns;
            pageBytes += ChunkDirectTabletReader.estimatePageBytes(valueChunk);
          }
        }
        statistics.recordSubset(columns, chunkBytes, pageBytes);
        currentSubsetTablets = 0;
        pendingChunks = null;
        ++nextChunkMetadataIndex;
        return;
      } catch (final IOException | RuntimeException | Error failure) {
        if (timeChunk != null) {
          timeChunk.close();
        }
        for (final Chunk valueChunk : valueChunks) {
          if (valueChunk != null) {
            valueChunk.close();
          }
        }
        chunkBlock.forceResize(0);
        throw failure;
      }
    }
  }

  private void closeCurrentReader() {
    if (currentReader != null) {
      currentReader.close();
      currentReader = null;
      pageBlock.forceResize(0);
      chunkBlock.forceResize(0);
    }
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    closeCurrentReader();
    pendingChunks = null;
    chunkMetadataList = Collections.emptyList();
    fieldIndexes.clear();
    metadataBlock.forceResize(0);
  }
}
