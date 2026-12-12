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
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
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

/**
 * Reads one aligned device directly from its chunk groups into tablets. It is the aligned-device
 * counterpart of {@link TsFileInsertionEventQueryParserTabletIterator}, which goes through {@code
 * TsFileReader.query} and a {@code RowRecord} per row.
 */
final class DirectAlignedQueryTabletIterator implements Iterator<Tablet>, AutoCloseable {

  private final TsFileSequenceReader reader;
  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final List<IMeasurementSchema> schemas;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private final List<AbstractAlignedChunkMetadata> chunkMetadataList;

  private int nextChunkMetadataIndex;
  private ChunkDirectTabletReader currentReader;
  private boolean closed;

  DirectAlignedQueryTabletIterator(
      final TsFileSequenceReader reader,
      final Map<String, TSDataType> measurementDataTypeMap,
      final IDeviceID deviceId,
      final List<String> measurements,
      final long startTime,
      final long endTime,
      final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet,
      final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications,
      final TabletStringInternPool tabletStringInternPool)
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
      schemas.add(new MeasurementSchema(measurement, dataType));
      dataTypes.add(dataType);
    }
    this.startTime = startTime;
    this.endTime = endTime;
    this.allocatedBlockForTablet = Objects.requireNonNull(allocatedBlockForTablet);
    this.modifications = modifications;
    this.chunkMetadataList = reader.getAlignedChunkMetadata(deviceId, false);
    long metadataBytes = 0;
    for (final AbstractAlignedChunkMetadata metadata : chunkMetadataList) {
      metadataBytes += PipeMemoryWeightUtil.calculateAlignedChunkMetaBytesUsed(metadata);
    }
    reserveMemory(metadataBytes);
    chunkMetadataList.sort(
        Comparator.comparingLong(
            metadata ->
                metadata == null || metadata.getTimeChunkMetadata() == null
                    ? Long.MAX_VALUE
                    : metadata.getTimeChunkMetadata().getOffsetOfChunkHeader()));
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    try {
      while (true) {
        if (currentReader != null) {
          if (currentReader.hasCurrentRow()) {
            return true;
          }
          if (currentReader.hasNextPage() && currentReader.loadNextPage()) {
            continue;
          }
          closeCurrentReader();
        }
        if (nextChunkMetadataIndex >= chunkMetadataList.size()) {
          closed = true;
          return false;
        }
        openNextReader();
      }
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
    return tablet;
  }

  private void reserveMemory(final long bytes) {
    if (bytes > 0 && allocatedBlockForTablet.getMemoryUsageInBytes() < bytes) {
      allocatedBlockForTablet.forceResize(bytes);
    }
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

      final Map<String, IChunkMetadata> valueMetadataMap = new HashMap<>();
      for (final IChunkMetadata valueMetadata : chunkMetadata.getValueChunkMetadataList()) {
        if (valueMetadata != null) {
          valueMetadataMap.putIfAbsent(valueMetadata.getMeasurementUid(), valueMetadata);
        }
      }

      boolean hasSelectedValueChunk = false;
      for (final String measurement : measurements) {
        if (valueMetadataMap.containsKey(measurement)) {
          hasSelectedValueChunk = true;
          break;
        }
      }
      if (!hasSelectedValueChunk) {
        // No selected column has data here: skip the time chunk as well.
        ++nextChunkMetadataIndex;
        continue;
      }

      Chunk timeChunk = null;
      final List<Chunk> valueChunks = new ArrayList<>(measurements.size());
      try {
        timeChunk = reader.readMemChunk((ChunkMetadata) chunkMetadata.getTimeChunkMetadata());
        for (final String measurement : measurements) {
          final IChunkMetadata valueMetadata = valueMetadataMap.get(measurement);
          valueChunks.add(
              valueMetadata == null ? null : reader.readMemChunk((ChunkMetadata) valueMetadata));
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
        reserveMemory(chunkBytes);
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
        throw failure;
      }
    }
  }

  private void closeCurrentReader() {
    if (currentReader != null) {
      currentReader.close();
      currentReader = null;
    }
  }

  @Override
  public void close() {
    closed = true;
    closeCurrentReader();
  }
}
