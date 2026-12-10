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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Reads a non-aligned device series by series. Each series is emitted as its own single-column
 * tablet; because non-aligned series have independent timestamp columns, no device-wide timestamp
 * union is needed for Pipe insertion.
 */
final class DirectNonalignedQueryTabletIterator implements Iterator<Tablet>, AutoCloseable {

  private static final int MAX_TABLET_ROWS =
      Math.max(1, PipeConfig.getInstance().getPipeDataStructureTabletRowSize());

  private final IDeviceID deviceId;
  private final String deviceIdString;
  private final List<String> measurements;
  private final List<IMeasurementSchema> schemas;
  private final List<TSDataType> dataTypes;
  private final long startTime;
  private final long endTime;
  private final TsFileInsertionEventParserMemoryBlock allocatedBlockForTablet;
  private final PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modificationMap;
  private final TsFileSequenceReader fileReader;

  private int measurementIndex;
  private int chunkIndex;
  private List<ChunkMetadata> currentChunks = Collections.emptyList();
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
            .collect(java.util.stream.Collectors.toList());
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
    this.modificationMap = modifications;
    this.fileReader = reader;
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
        if (!advanceChunk()) {
          closed = true;
          return false;
        }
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
    try {
      final Tablet tablet =
          new Tablet(deviceIdString, Collections.singletonList(currentSchema), MAX_TABLET_ROWS);
      currentReader.fillTablet(tablet, MAX_TABLET_ROWS);
      PipeTabletUtils.compactBitMaps(tablet);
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
      return tablet;
    } catch (final RuntimeException e) {
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_BUILD_TABLET, e);
    }
  }

  private boolean advanceChunk() throws IOException {
    while (true) {
      if (chunkIndex < currentChunks.size()) {
        final ChunkMetadata chunkMetadata = currentChunks.get(chunkIndex++);
        if (chunkMetadata == null
            || chunkMetadata.getEndTime() < startTime
            || chunkMetadata.getStartTime() > endTime) {
          continue;
        }
        final boolean hasMods = modificationMap != null && !modificationMap.isEmpty();
        final ModsOperationUtil.ModsInfo modsInfo =
            hasMods
                ? ModsOperationUtil.initializeMeasurementMods(
                        deviceId,
                        Collections.singletonList(measurements.get(measurementIndex)),
                        modificationMap,
                        false)
                    .get(0)
                : null;
        final Chunk chunk = fileReader.readMemChunk(chunkMetadata);
        currentReader =
            new SeriesChunkDirectTabletReader(
                chunk, currentDataType, startTime, endTime, hasMods, modsInfo, false);
        return true;
      }

      closeCurrentReader();
      if (measurementIndex >= measurements.size()) {
        return false;
      }
      currentSchema = schemas.get(measurementIndex);
      currentDataType = dataTypes.get(measurementIndex);
      currentChunks =
          fileReader.getChunkMetadataList(deviceId, measurements.get(measurementIndex), false);
      chunkIndex = 0;
      ++measurementIndex;
      if (currentChunks.isEmpty()) {
        continue;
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
