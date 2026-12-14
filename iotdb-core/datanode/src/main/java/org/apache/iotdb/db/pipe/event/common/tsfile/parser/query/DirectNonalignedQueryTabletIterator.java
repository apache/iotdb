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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Reads a non-aligned device series by series in the physical chunk order of the TsFile.
 *
 * <p>Every selected series is emitted as its own single-column tablet; no device-wide timestamp
 * union is built. Sorting the selected chunks by their file offset makes the reads sequential and
 * lets unselected series be skipped without random `readMemChunk` calls, which is the behavior the
 * scan parser already has.
 */
final class DirectNonalignedQueryTabletIterator implements Iterator<Tablet>, AutoCloseable {

  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final List<IMeasurementSchema> schemas;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final TsFileInsertionEventParserMemoryBlock metadataBlock;
  private final TsFileInsertionEventParserMemoryBlock chunkBlock;
  private final TsFileInsertionEventParserMemoryBlock pageBlock;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modificationMap;
  private final TsFileSequenceReader fileReader;

  private final List<ChunkEntry> entries = new ArrayList<>();
  private int entryIndex;
  private DirectQueryChunk pendingChunk;
  private SeriesChunkDirectTabletReader currentReader;
  private IMeasurementSchema currentSchema;
  private TSDataType currentDataType;
  private boolean closed;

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
    this.metadataBlock = metadataBlock;
    this.chunkBlock = chunkBlock;
    this.pageBlock = pageBlock;
    this.allocatedBlockForTablet = Objects.requireNonNull(allocatedBlockForTablet);
    this.modificationMap = modifications;
    this.fileReader = reader;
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
          if (currentReader.hasCurrentRow()
              || (currentReader.hasNextPage()
                  && currentReader.loadNextPage(pageBlock::forceResize))) {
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
              Collections.singletonList(currentDataType),
              0,
              currentReader.binaryValueBytes(),
              currentReader.pageRowCount(),
              currentReader.remainingRows());
      if (allocatedBlockForTablet.getMemoryUsageInBytes() < rowCountAndMemorySize.getRight()) {
        allocatedBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
      }
      final Tablet tablet =
          new Tablet(
              deviceIdString,
              Collections.singletonList(currentSchema),
              rowCountAndMemorySize.getLeft());
      currentReader.fillTablet(tablet, rowCountAndMemorySize.getLeft());
      PipeTabletUtils.compactBitMaps(tablet);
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
    long metadataBytes = 0;
    final boolean hasMods = modificationMap != null && !modificationMap.isEmpty();
    // Walk the device metadata once and pick the selected measurements out of it, instead of
    // issuing one metadata query per measurement.
    final Map<String, List<ChunkMetadata>> deviceChunks =
        fileReader.readChunkMetadataInDevice(deviceId);
    for (int field = 0; field < measurements.size(); ++field) {
      final String measurement = measurements.get(field);
      final ModsOperationUtil.ModsInfo modsInfo =
          hasMods
              ? ModsOperationUtil.initializeMeasurementMods(
                      deviceId, Collections.singletonList(measurement), modificationMap, false)
                  .get(0)
              : null;
      for (final ChunkMetadata chunkMetadata :
          deviceChunks.getOrDefault(measurement, Collections.emptyList())) {
        if (chunkMetadata != null
            && chunkMetadata.getEndTime() >= startTime
            && chunkMetadata.getStartTime() <= endTime) {
          metadataBytes += chunkMetadata.getRetainedSizeInBytes();
          entries.add(
              new ChunkEntry(
                  measurement,
                  schemas.get(field),
                  dataTypes.get(field),
                  chunkMetadata,
                  hasMods,
                  modsInfo));
        }
      }
    }
    entries.sort(Comparator.comparingLong(entry -> entry.metadata.getOffsetOfChunkHeader()));
    metadataBlock.forceResize(metadataBytes);
  }

  private boolean openNextChunk() throws IOException {
    if (entryIndex >= entries.size()) {
      return false;
    }
    final ChunkEntry entry = entries.get(entryIndex);
    currentSchema = entry.schema;
    currentDataType = entry.dataType;
    Chunk chunk = null;
    try {
      if (pendingChunk == null) {
        pendingChunk = new DirectQueryChunk(fileReader, entry.metadata);
      }
      chunkBlock.forceResize(pendingChunk.header().getDataSize());
      chunk = pendingChunk.readBody(fileReader);
      chunkBlock.forceResize(PipeMemoryWeightUtil.calculateChunkRamBytesUsed(chunk));
      currentReader =
          new SeriesChunkDirectTabletReader(
              chunk, entry.dataType, startTime, endTime, entry.hasMods, entry.modsInfo, false);
      pendingChunk = null;
      ++entryIndex;
      return true;
    } catch (final IOException | RuntimeException | Error failure) {
      if (chunk != null) {
        chunk.close();
      }
      chunkBlock.forceResize(0);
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
    pendingChunk = null;
    entries.clear();
    metadataBlock.forceResize(0);
  }

  private static final class ChunkEntry {
    private final String measurement;
    private final IMeasurementSchema schema;
    private final TSDataType dataType;
    private final ChunkMetadata metadata;
    private final boolean hasMods;
    private final ModsOperationUtil.ModsInfo modsInfo;

    private ChunkEntry(
        final String measurement,
        final IMeasurementSchema schema,
        final TSDataType dataType,
        final ChunkMetadata metadata,
        final boolean hasMods,
        final ModsOperationUtil.ModsInfo modsInfo) {
      this.measurement = measurement;
      this.schema = schema;
      this.dataType = dataType;
      this.metadata = metadata;
      this.hasMods = hasMods;
      this.modsInfo = modsInfo;
    }
  }
}
