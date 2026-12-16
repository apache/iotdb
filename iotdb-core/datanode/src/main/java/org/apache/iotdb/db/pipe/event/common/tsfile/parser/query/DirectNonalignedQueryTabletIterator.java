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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.enums.TSDataType;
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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.stream.Collectors;

/**
 * Reads a non-aligned device series by series in the physical chunk order of the TsFile.
 *
 * <p>Every selected series is emitted as its own single-column tablet; no device-wide timestamp
 * union is built. Merging per-series cursors by file offset makes the reads sequential and lets
 * unselected series be skipped without random `readMemChunk` calls, which is the behavior the scan
 * parser already has.
 */
final class DirectNonalignedQueryTabletIterator implements Iterator<Tablet>, AutoCloseable {

  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final List<List<IMeasurementSchema>> singleColumnSchemas;
  private final List<List<TSDataType>> singleColumnDataTypes;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final TsFileInsertionEventParserMemoryBlock metadataBlock;
  private final TsFileInsertionEventParserMemoryBlock chunkBlock;
  private final TsFileInsertionEventParserMemoryBlock pageBlock;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modificationMap;
  private final TsFileSequenceReader dataReader;
  private final TsFileSequenceReader metadataReader;

  private final PriorityQueue<SeriesCursor> entries =
      new PriorityQueue<>(
          Comparator.comparingLong(cursor -> cursor.metadata.getOffsetOfChunkHeader()));
  private DirectQueryChunk pendingChunk;
  private DirectQueryChunk.Window pendingWindow;
  private boolean pendingWindowResolved;
  private Chunk pendingBody;
  private long pendingBodyMemory;
  private SeriesChunkDirectTabletReader currentReader;
  private List<IMeasurementSchema> currentSchemaList;
  private List<TSDataType> currentDataTypeList;
  private TSDataType currentDataType;
  private boolean closed;
  private final TsFileInsertionEventQueryParser.QueryStatistics statistics;
  private int currentSubsetTablets;

  DirectNonalignedQueryTabletIterator(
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

  DirectNonalignedQueryTabletIterator(
      final TsFileSequenceReader dataReader,
      final TsFileSequenceReader metadataReader,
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
    this.deviceId = deviceId;
    this.deviceIdString = tabletStringInternPool.intern(deviceId.toString());
    this.measurements =
        measurements.stream()
            .filter(measurement -> measurement != null && !measurement.isEmpty())
            .map(tabletStringInternPool::intern)
            .sorted()
            .collect(Collectors.toList());
    this.singleColumnSchemas = new ArrayList<>(this.measurements.size());
    this.singleColumnDataTypes = new ArrayList<>(this.measurements.size());
    this.dataTypes = new ArrayList<>(this.measurements.size());
    for (final String measurement : this.measurements) {
      final TSDataType dataType = measurementDataTypeMap.get(deviceIdString + "." + measurement);
      singleColumnSchemas.add(
          Collections.singletonList(new MeasurementSchema(measurement, dataType)));
      singleColumnDataTypes.add(Collections.singletonList(dataType));
      dataTypes.add(dataType);
    }
    this.startTime = startTime;
    this.endTime = endTime;
    this.metadataBlock = metadataBlock;
    this.chunkBlock = chunkBlock;
    this.pageBlock = pageBlock;
    this.allocatedBlockForTablet = Objects.requireNonNull(allocatedBlockForTablet);
    this.modificationMap = modifications;
    this.dataReader = dataReader;
    this.metadataReader = metadataReader;
    this.statistics = statistics;
    initialize();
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
        if (!openNextChunk()) {
          close();
          return false;
        }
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
    try {
      final Pair<Integer, Integer> rowCountAndMemorySize =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
              currentDataTypeList,
              0,
              currentReader.binaryValueBytes(),
              currentReader.pageRowCount(),
              currentReader.remainingRows());
      if (allocatedBlockForTablet.getMemoryUsageInBytes() < rowCountAndMemorySize.getRight()) {
        allocatedBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
      }
      final Tablet tablet =
          new Tablet(deviceIdString, currentSchemaList, rowCountAndMemorySize.getLeft());
      currentReader.fillTablet(tablet, rowCountAndMemorySize.getLeft());
      PipeTabletUtils.compactBitMaps(tablet);
      if (tablet.getRowSize() > 0) {
        ++currentSubsetTablets;
        statistics.recordSubsetTablets(currentSubsetTablets);
      }
      return tablet;
    } catch (final RuntimeException e) {
      if (LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
        throw e;
      }
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_BUILD_TABLET, e);
    }
  }

  private void initialize() throws IOException {
    if (measurements.isEmpty() || startTime > endTime) {
      metadataBlock.forceResize(0L);
      return;
    }
    long metadataBytes = 0L;
    final boolean hasMods = modificationMap != null && !modificationMap.isEmpty();
    final Map<String, TimeseriesMetadata> selected =
        metadataReader.readTimeseriesMetadataForMeasurements(deviceId, measurements, true);
    for (int field = 0; field < measurements.size(); ++field) {
      final String measurement = measurements.get(field);
      final TimeseriesMetadata series = selected.get(measurement);
      if (series == null
          || series.getStatistics().getCount() == 0
          || series.getStatistics().getEndTime() < startTime
          || series.getStatistics().getStartTime() > endTime) {
        continue;
      }
      final ModsOperationUtil.ModsInfo modsInfo =
          hasMods
              ? ModsOperationUtil.initializeMeasurementMods(
                      deviceId, Collections.singletonList(measurement), modificationMap, false)
                  .get(0)
              : null;
      if (covered(
          series.getStatistics().getStartTime(), series.getStatistics().getEndTime(), modsInfo)) {
        continue;
      }
      final List<ChunkMetadata> surviving = new ArrayList<>();
      for (final IChunkMetadata candidate : series.getChunkMetadataList()) {
        if (candidate == null
            || candidate.getStatistics().getCount() == 0
            || candidate.getEndTime() < startTime
            || candidate.getStartTime() > endTime
            || covered(candidate.getStartTime(), candidate.getEndTime(), modsInfo)) {
          continue;
        }
        final ChunkMetadata chunk = (ChunkMetadata) candidate;
        surviving.add(chunk);
        metadataBytes += chunk.getRetainedSizeInBytes();
      }
      if (!surviving.isEmpty()) {
        entries.add(
            new SeriesCursor(
                field,
                surviving.iterator(),
                modsInfo == null || modsInfo.getMods().isEmpty() ? null : modsInfo));
      }
    }
    metadataBlock.forceResize(metadataBytes);
  }

  private boolean openNextChunk() throws IOException {
    while (!entries.isEmpty()) {
      final SeriesCursor entry = entries.element();
      if (pendingChunk == null) {
        pendingChunk = new DirectQueryChunk(dataReader, entry.metadata);
      }
      if (!pendingWindowResolved) {
        pendingWindow = pendingChunk.window(dataReader, startTime, endTime, null);
        pendingWindowResolved = true;
      }
      if (pendingWindow != null && pendingWindow.isEmpty()) {
        clearPendingChunk();
        chunkBlock.forceResize(0L);
        advanceHeap(entry);
        continue;
      }
      openChunk(entry, pendingWindow);
      clearPendingChunk();
      advanceHeap(entry);
      return true;
    }
    return false;
  }

  private void clearPendingChunk() {
    pendingChunk = null;
    pendingWindow = null;
    pendingWindowResolved = false;
    if (pendingBody != null) {
      pendingBody.close();
      pendingBody = null;
    }
    pendingBodyMemory = 0L;
  }

  private void advanceHeap(final SeriesCursor entry) {
    entries.remove();
    if (entry.advance()) {
      entries.add(entry);
    }
  }

  private void openChunk(final SeriesCursor entry, final DirectQueryChunk.Window window)
      throws IOException {
    currentSchemaList = singleColumnSchemas.get(entry.field);
    currentDataTypeList = singleColumnDataTypes.get(entry.field);
    currentDataType = dataTypes.get(entry.field);
    try {
      if (pendingBody == null) {
        pendingBodyMemory = pendingChunk.bodySize(window);
        chunkBlock.forceResize(pendingBodyMemory);
        pendingBody = pendingChunk.readBody(dataReader, window);
      }
      final long chunkMemory = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(pendingBody);
      if (chunkBlock.getMemoryUsageInBytes() != chunkMemory) {
        chunkBlock.forceResize(chunkMemory);
      }
      currentReader =
          new SeriesChunkDirectTabletReader(
              pendingBody,
              currentDataType,
              startTime,
              endTime,
              entry.modsInfo != null,
              entry.modsInfo,
              false);
      final long pageBytes = ChunkDirectTabletReader.estimatePageBytes(pendingBody);
      statistics.recordSubset(1, chunkMemory, pageBytes);
      currentSubsetTablets = 0;
      pendingBody = null;
      pendingBodyMemory = 0L;
    } catch (final IOException | RuntimeException | Error failure) {
      if (!LoadTsFileDataTypeConverter.isMemoryPressureException(failure)) {
        if (pendingBody != null) {
          pendingBody.close();
          pendingBody = null;
        }
        pendingBodyMemory = 0L;
        chunkBlock.forceResize(0L);
      }
      throw failure;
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
    clearPendingChunk();
    entries.clear();
    chunkBlock.forceResize(0L);
    pageBlock.forceResize(0L);
    metadataBlock.forceResize(0L);
  }

  private boolean covered(final long start, final long end, final ModsOperationUtil.ModsInfo info) {
    if (info == null || info.getMods().isEmpty()) {
      return false;
    }
    long next = Math.max(start, startTime);
    final long last = Math.min(end, endTime);
    final List<ModEntry> mods = info.getMods();
    int low = 0;
    int high = mods.size();
    // Measurement mods are sorted and merged, so their end times are monotone.
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (mods.get(mid).getTimeRange().getMax() < next) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    for (int i = low; i < mods.size(); ++i) {
      final var range = mods.get(i).getTimeRange();
      if (range.getMin() > next) {
        return false;
      }
      if (range.getMax() >= last) {
        return true;
      }
      next = range.getMax() + 1;
    }
    return false;
  }

  private final class SeriesCursor {
    private final int field;
    private final Iterator<ChunkMetadata> chunks;
    private final ModsOperationUtil.ModsInfo modsInfo;
    private ChunkMetadata metadata;

    private SeriesCursor(
        final int field,
        final Iterator<ChunkMetadata> chunks,
        final ModsOperationUtil.ModsInfo modsInfo) {
      this.field = field;
      this.chunks = chunks;
      this.modsInfo = modsInfo;
      metadata = chunks.next();
    }

    private boolean advance() {
      while (chunks.hasNext()) {
        final ChunkMetadata candidate = chunks.next();
        if (candidate.getStatistics().getCount() > 0
            && candidate.getEndTime() >= startTime
            && candidate.getStartTime() <= endTime
            && !covered(candidate.getStartTime(), candidate.getEndTime(), modsInfo)) {
          metadata = candidate;
          return true;
        }
      }
      return false;
    }
  }
}
