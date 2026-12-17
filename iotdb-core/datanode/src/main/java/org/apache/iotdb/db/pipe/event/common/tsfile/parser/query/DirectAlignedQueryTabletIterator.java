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
import org.apache.iotdb.commons.pipe.config.PipeConfig;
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
import java.util.Arrays;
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

  private final TsFileSequenceReader dataReader;
  private final TsFileSequenceReader metadataReader;
  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final Map<String, Integer> fieldIndexes = new HashMap<>();
  private final List<IMeasurementSchema> schemas;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications;
  private final boolean hasMods;
  private final ModsOperationUtil.ModsInfo timeModsInfo;
  private final Map<String, ModsOperationUtil.ModsInfo> fieldModsCache = new HashMap<>();
  private final TsFileInsertionEventParserMemoryBlock metadataBlock;
  private final TsFileInsertionEventParserMemoryBlock chunkBlock;
  private final TsFileInsertionEventParserMemoryBlock pageBlock;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private List<AbstractAlignedChunkMetadata> chunkMetadataList;

  private int nextChunkMetadataIndex;
  private DirectQueryChunk[] pendingChunks;
  private long retainedRunBytes;
  private long[] globalChunkHeaderOffsets = new long[0];
  private DirectQueryChunk.Window[] pendingWindows;
  private Chunk sharedTimeChunk;
  private Chunk deferredValue;
  private List<Integer> selectedFields;
  private int nextField;
  private List<IMeasurementSchema> subsetSchemas;
  private List<TSDataType> subsetTypes;
  private ChunkDirectTabletReader currentReader;
  private boolean closed;
  private final TsFileInsertionEventQueryParser.QueryStatistics statistics;
  private int currentSubsetTablets;

  DirectAlignedQueryTabletIterator(
      final TsFileSequenceReader dataReader,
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
        dataReader,
        dataReader,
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
      final TsFileSequenceReader dataReader,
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
    this(
        dataReader,
        dataReader,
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
        statistics);
  }

  DirectAlignedQueryTabletIterator(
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
    this.dataReader = dataReader;
    this.metadataReader = metadataReader;
    this.deviceId = deviceId;
    this.deviceIdString = tabletStringInternPool.intern(deviceId.toString());
    this.measurements =
        measurements.stream()
            .filter(measurement -> measurement != null && !measurement.isEmpty())
            .map(tabletStringInternPool::intern)
            .distinct()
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
    this.hasMods = modifications != null && !modifications.isEmpty();
    this.timeModsInfo =
        hasMods ? ModsOperationUtil.initializeTimeMods(deviceId, modifications, false) : null;
    final List<String> projection = new ArrayList<>(this.measurements.size() + 1);
    projection.addAll(this.measurements);
    projection.add("");
    final Map<String, TimeseriesMetadata> selected =
        metadataReader.readTimeseriesMetadataForMeasurements(deviceId, projection, true);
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
    if (hasFullyCoveredChunkGroup(chunkMetadataList)) {
      // A fully covered chunk group can merge its header and body reads. Resolve every chunk in
      // the group (including unselected columns) so the next header offset is an exact chunk
      // boundary rather than the end of the next selected column.
      chunkMetadataList = new ArrayList<>(metadataReader.getAlignedChunkMetadata(deviceId, false));
      chunkMetadataList.removeIf(
          group ->
              group == null
                  || group.getTimeChunkMetadata() == null
                  || group.getTimeChunkMetadata().getEndTime() < startTime
                  || group.getTimeChunkMetadata().getStartTime() > endTime);
    }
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
                  subsetTypes,
                  0,
                  currentReader.binaryValueBytes(),
                  currentReader.pageRowCount(),
                  currentReader.remainingRows());
          if (allocatedBlockForTablet.getMemoryUsageInBytes() < rowCountAndMemorySize.getRight()) {
            allocatedBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
          }
          tablet = new Tablet(deviceIdString, subsetSchemas, rowCountAndMemorySize.getLeft());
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

  private ModsOperationUtil.ModsInfo getFieldMods(final String measurement) {
    return fieldModsCache.computeIfAbsent(
        measurement,
        name ->
            ModsOperationUtil.initializeMeasurementMods(
                    deviceId, Collections.singletonList(name), modifications, false)
                .get(0));
  }

  private boolean isFieldFullyDeleted(
      final String measurement, final long rangeStart, final long rangeEnd) {
    if (!hasMods) {
      return false;
    }
    return isCoveredByMods(getFieldMods(measurement), rangeStart, rangeEnd);
  }

  private boolean isTimeRangeFullyDeleted(final long rangeStart, final long rangeEnd) {
    return hasMods && isCoveredByMods(timeModsInfo, rangeStart, rangeEnd);
  }

  private boolean isCoveredByMods(
      final ModsOperationUtil.ModsInfo info, final long min, final long max) {
    if (info == null || info.getMods().isEmpty()) {
      return false;
    }
    final long from = Math.max(startTime, min);
    final long to = Math.min(endTime, max);
    if (from > to) {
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
    final var range = mods.get(low).getTimeRange();
    return range.getMin() <= from && range.getMax() >= to;
  }

  void setGlobalChunkHeaderOffsets(final long[] globalChunkHeaderOffsets) {
    this.globalChunkHeaderOffsets =
        globalChunkHeaderOffsets == null ? new long[0] : globalChunkHeaderOffsets;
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
        final List<IChunkMetadata> values = new ArrayList<>();
        for (final IChunkMetadata value : chunkMetadata.getValueChunkMetadataList()) {
          if (value != null
              && value.getStatistics().getCount() > 0
              && value.getEndTime() >= startTime
              && value.getStartTime() <= endTime
              && fieldIndexes.containsKey(value.getMeasurementUid())
              && !isFieldFullyDeleted(
                  value.getMeasurementUid(), value.getStartTime(), value.getEndTime())) {
            values.add(value);
          }
        }
        if (values.isEmpty()
            || isTimeRangeFullyDeleted(
                chunkMetadata.getTimeChunkMetadata().getStartTime(),
                chunkMetadata.getTimeChunkMetadata().getEndTime())) {
          ++nextChunkMetadataIndex;
          continue;
        }
        // Keep headers, page probes and subset boundaries in file order. Only the final tablet
        // columns need to be in logical order.
        values.sort(Comparator.comparingLong(IChunkMetadata::getOffsetOfChunkHeader));
        final boolean sequential =
            startTime <= chunkMetadata.getStartTime()
                && endTime >= chunkMetadata.getEndTime()
                && !DirectQueryChunk.isEncrypted(dataReader);
        final List<IChunkMetadata> allChunks =
            sequential ? sortedChunkMetadata(chunkMetadata) : Collections.emptyList();
        final Map<Long, Long> nextChunkOffsets =
            sequential ? nextChunkOffsets(allChunks) : Collections.emptyMap();
        if (sequential && !allChunks.isEmpty()) {
          final long finalChunkOffset =
              allChunks.get(allChunks.size() - 1).getOffsetOfChunkHeader();
          if (globalChunkHeaderOffsets.length > 0) {
            final int index = Arrays.binarySearch(globalChunkHeaderOffsets, finalChunkOffset);
            if (index >= 0
                && index + 1 < globalChunkHeaderOffsets.length
                && globalChunkHeaderOffsets[index + 1] > finalChunkOffset) {
              nextChunkOffsets.put(finalChunkOffset, globalChunkHeaderOffsets[index + 1]);
            }
          }
        }
        final boolean fullGroupSelected = sequential && allChunks.size() == values.size() + 1;
        final long lastChunkOffset =
            fullGroupSelected ? allChunks.get(allChunks.size() - 1).getOffsetOfChunkHeader() : -1L;
        final DirectQueryChunk[] chunks = new DirectQueryChunk[values.size() + 1];
        chunks[0] =
            newDirectChunk(
                (ChunkMetadata) chunkMetadata.getTimeChunkMetadata(),
                nextChunkOffsets,
                sequential,
                lastChunkOffset);
        selectedFields = new ArrayList<>(values.size());
        for (final IChunkMetadata value : values) {
          final DirectQueryChunk chunk =
              newDirectChunk((ChunkMetadata) value, nextChunkOffsets, sequential, lastChunkOffset);
          if (chunk.header() == null || chunk.header().getDataSize() > 0) {
            selectedFields.add(fieldIndexes.get(value.getMeasurementUid()));
            chunks[selectedFields.size()] = chunk;
          }
        }
        if (selectedFields.isEmpty()) {
          ++nextChunkMetadataIndex;
          continue;
        }
        pendingWindows =
            sequential ? null : DirectQueryChunk.windows(dataReader, chunks, startTime, endTime);
        final DirectQueryChunk.Run run = sequential ? attachChunkRun(allChunks, chunks) : null;
        if (run != null) {
          // Charge the whole run before reading it, and keep the charge until the last chunk
          // referring to the buffer is released. Charging only the current subset would let the
          // pipe memory manager miss most of the retained run when a wide group is split.
          final long previousRetainedRunBytes = retainedRunBytes;
          final long runBytes = run.length();
          chunkBlock.forceResize(runBytes);
          retainedRunBytes = runBytes;
          if (!run.load(dataReader)) {
            retainedRunBytes = previousRetainedRunBytes;
            chunkBlock.forceResize(previousRetainedRunBytes);
          }
        }
        if (fullGroupSelected && chunks[chunks.length - 1].header() == null) {
          chunks[chunks.length - 1].ensureHeader(dataReader);
        }
        if (pendingWindows != null && pendingWindows[0].isEmpty()) {
          pendingWindows = null;
          Arrays.fill(chunks, null);
          ++nextChunkMetadataIndex;
          continue;
        }
        pendingChunks = chunks;
        nextField = 0;
      }

      Chunk timeChunk = null;
      final List<Chunk> valueChunks = new ArrayList<>();
      try {
        final long budget = PipeConfig.getInstance().getPipeMaxReaderChunkSize();
        final DirectQueryChunk.Window timeWindow = windowAt(0);
        final int first = nextField + 1;
        final long timeBytes =
            sharedTimeChunk == null
                ? pendingChunks[0].bodySize(timeWindow)
                : PipeMemoryWeightUtil.calculateChunkRamBytesUsed(sharedTimeChunk);
        if (deferredValue == null) {
          resizeChunkBlock(timeBytes + pendingChunks[first].bodySize(windowAt(first)));
        }
        if (sharedTimeChunk == null) {
          sharedTimeChunk = pendingChunks[0].readBody(dataReader, timeWindow);
        }
        timeChunk =
            new Chunk(
                sharedTimeChunk.getHeader(),
                sharedTimeChunk.getData().duplicate(),
                sharedTimeChunk.getDeleteIntervalList(),
                sharedTimeChunk.getChunkStatistic(),
                sharedTimeChunk.getEncryptParam());
        long chunkBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
        // Chunk retained size includes a fixed wrapper and an aligned backing array. Use the
        // time chunk to bound this overhead before reading another value body.
        final long overhead = chunkBytes - timeChunk.getData().capacity() + Long.BYTES - 1;
        long pageBytes = ChunkDirectTabletReader.estimateTimePageBytes(timeChunk);
        final List<Integer> order = new ArrayList<>();
        for (int i = nextField; i < selectedFields.size(); ++i) {
          final int index = i + 1;
          if (i > nextField) {
            final long reservation =
                chunkBytes + overhead + pendingChunks[index].bodySize(windowAt(index));
            if (budget > 0 && (reservation > budget || pageBytes >= budget)) {
              break;
            }
            try {
              resizeChunkBlock(reservation);
            } catch (final RuntimeException e) {
              if (i > nextField && LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
                break;
              }
              throw e;
            }
          }
          final Chunk value =
              deferredValue == null
                  ? pendingChunks[index].readBody(dataReader, windowAt(index))
                  : deferredValue;
          deferredValue = null;
          valueChunks.add(value);
          final long bytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(value);
          final long page = ChunkDirectTabletReader.estimatePageBytes(value);
          if (i > nextField
              && budget > 0
              && (chunkBytes + bytes > budget || pageBytes + page > budget)) {
            // The decoded page cost is known only after reading the body. Keep one lookahead
            // when it fits the chunk budget, charging it until the next subset takes ownership.
            valueChunks.remove(valueChunks.size() - 1);
            if (chunkBytes + bytes <= budget) {
              deferredValue = value;
            } else {
              value.close();
            }
            break;
          }
          chunkBytes += bytes;
          pageBytes += page;
          order.add(i);
        }
        resizeChunkBlock(
            chunkBytes + PipeMemoryWeightUtil.calculateChunkRamBytesUsed(deferredValue));
        order.sort(Comparator.comparingInt(selectedFields::get));
        final List<Chunk> logicalChunks = new ArrayList<>(order.size());
        final List<String> subsetMeasurements = new ArrayList<>(order.size());
        subsetSchemas = new ArrayList<>(order.size());
        subsetTypes = new ArrayList<>(order.size());
        for (final int i : order) {
          final int field = selectedFields.get(i);
          logicalChunks.add(valueChunks.get(i - nextField));
          subsetMeasurements.add(measurements.get(field));
          subsetSchemas.add(schemas.get(field));
          subsetTypes.add(dataTypes.get(field));
        }
        final List<ModsOperationUtil.ModsInfo> fieldModsInfos =
            hasMods
                ? subsetMeasurements.stream().map(this::getFieldMods).collect(Collectors.toList())
                : Collections.emptyList();
        currentReader =
            new ChunkDirectTabletReader(
                timeChunk,
                logicalChunks,
                subsetTypes,
                0,
                startTime,
                endTime,
                hasMods,
                fieldModsInfos,
                timeModsInfo,
                ChunkDirectTabletReader.RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL,
                false);
        statistics.recordSubset(valueChunks.size(), chunkBytes, pageBytes);
        currentSubsetTablets = 0;
        nextField += valueChunks.size();
        if (nextField == selectedFields.size()) {
          pendingChunks = null;
          pendingWindows = null;
          ++nextChunkMetadataIndex;
        }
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
        if (deferredValue != null) {
          deferredValue.close();
          deferredValue = null;
        }
        if (sharedTimeChunk != null
            && LoadTsFileDataTypeConverter.isMemoryPressureException(failure)) {
          resizeChunkBlock(PipeMemoryWeightUtil.calculateChunkRamBytesUsed(sharedTimeChunk));
        } else {
          releaseTimeChunk();
        }
        throw failure;
      }
    }
  }

  private boolean hasFullyCoveredChunkGroup(
      final List<AbstractAlignedChunkMetadata> chunkMetadataList) {
    for (final AbstractAlignedChunkMetadata metadata : chunkMetadataList) {
      if (metadata != null
          && metadata.getTimeChunkMetadata() != null
          && startTime <= metadata.getTimeChunkMetadata().getStartTime()
          && endTime >= metadata.getTimeChunkMetadata().getEndTime()) {
        return true;
      }
    }
    return false;
  }

  private static List<IChunkMetadata> sortedChunkMetadata(
      final AbstractAlignedChunkMetadata chunkMetadata) {
    final List<IChunkMetadata> chunks = new ArrayList<>();
    if (chunkMetadata.getTimeChunkMetadata() != null) {
      chunks.add(chunkMetadata.getTimeChunkMetadata());
    }
    for (final IChunkMetadata value : chunkMetadata.getValueChunkMetadataList()) {
      if (value != null) {
        chunks.add(value);
      }
    }
    chunks.sort(Comparator.comparingLong(IChunkMetadata::getOffsetOfChunkHeader));
    return chunks;
  }

  private static Map<Long, Long> nextChunkOffsets(final List<IChunkMetadata> chunks) {
    final Map<Long, Long> result = new HashMap<>();
    for (int i = 0; i + 1 < chunks.size(); ++i) {
      result.put(
          chunks.get(i).getOffsetOfChunkHeader(), chunks.get(i + 1).getOffsetOfChunkHeader());
    }
    return result;
  }

  private DirectQueryChunk newDirectChunk(
      final ChunkMetadata metadata,
      final Map<Long, Long> nextChunkOffsets,
      final boolean sequential,
      final long lastChunkOffset)
      throws IOException {
    if (sequential) {
      final Long endOffset = nextChunkOffsets.get(metadata.getOffsetOfChunkHeader());
      if (endOffset != null
          && endOffset > metadata.getOffsetOfChunkHeader()
          && endOffset - metadata.getOffsetOfChunkHeader() <= Integer.MAX_VALUE) {
        return DirectQueryChunk.sequential(metadata, endOffset);
      }
      if (metadata.getOffsetOfChunkHeader() == lastChunkOffset) {
        return DirectQueryChunk.deferred(metadata);
      }
    }
    return new DirectQueryChunk(dataReader, metadata);
  }

  private DirectQueryChunk.Run attachChunkRun(
      final List<IChunkMetadata> allChunks, final DirectQueryChunk[] selectedChunks)
      throws IOException {
    if (allChunks.size() < 2 || selectedChunks.length != allChunks.size()) {
      return null;
    }
    final Map<Long, DirectQueryChunk> byOffset = new HashMap<>();
    for (final DirectQueryChunk chunk : selectedChunks) {
      if (chunk != null) {
        byOffset.put(chunk.metadata().getOffsetOfChunkHeader(), chunk);
      }
    }
    final DirectQueryChunk finalChunk =
        byOffset.get(allChunks.get(allChunks.size() - 1).getOffsetOfChunkHeader());
    final boolean includeFinalChunk = finalChunk != null && finalChunk.canReadSequentially();
    final DirectQueryChunk[] members =
        new DirectQueryChunk[allChunks.size() - (includeFinalChunk ? 0 : 1)];
    for (int i = 0; i < members.length; ++i) {
      final DirectQueryChunk member = byOffset.get(allChunks.get(i).getOffsetOfChunkHeader());
      if (member == null || !member.canReadSequentially()) {
        return null;
      }
      members[i] = member;
    }
    final long runStart = members[0].metadata().getOffsetOfChunkHeader();
    final long runEnd =
        includeFinalChunk
            ? finalChunk.endOffset()
            : allChunks.get(allChunks.size() - 1).getOffsetOfChunkHeader();
    final long runLength = runEnd - runStart;
    final long budget = PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    if (runLength <= 0 || runLength > Integer.MAX_VALUE || (budget > 0 && runLength > budget)) {
      return null;
    }
    final DirectQueryChunk.Run run = new DirectQueryChunk.Run(members, includeFinalChunk);
    for (final DirectQueryChunk member : members) {
      member.attachRun(run);
    }
    return run;
  }

  private void resizeChunkBlock(final long bytes) {
    chunkBlock.forceResize(Math.max(bytes, retainedRunBytes));
  }

  private DirectQueryChunk.Window windowAt(int index) {
    return pendingWindows == null ? DirectQueryChunk.Window.FULL : pendingWindows[index];
  }

  private void closeCurrentReader() {
    if (currentReader != null) {
      currentReader.close();
      currentReader = null;
      pageBlock.forceResize(0);
      if (pendingChunks == null || closed) {
        releaseTimeChunk();
      } else {
        resizeChunkBlock(
            PipeMemoryWeightUtil.calculateChunkRamBytesUsed(sharedTimeChunk)
                + PipeMemoryWeightUtil.calculateChunkRamBytesUsed(deferredValue));
      }
    }
  }

  private void releaseTimeChunk() {
    retainedRunBytes = 0;
    if (deferredValue != null) {
      deferredValue.close();
      deferredValue = null;
    }
    if (sharedTimeChunk != null) {
      sharedTimeChunk.close();
      sharedTimeChunk = null;
    }
    chunkBlock.forceResize(0);
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    closeCurrentReader();
    if (sharedTimeChunk != null) {
      releaseTimeChunk();
    }
    selectedFields = null;
    pendingChunks = null;
    pendingWindows = null;
    chunkMetadataList = Collections.emptyList();
    fieldIndexes.clear();
    fieldModsCache.clear();
    if (retainedRunBytes != 0) {
      retainedRunBytes = 0;
      chunkBlock.forceResize(0);
    }
    metadataBlock.forceResize(0);
  }
}
