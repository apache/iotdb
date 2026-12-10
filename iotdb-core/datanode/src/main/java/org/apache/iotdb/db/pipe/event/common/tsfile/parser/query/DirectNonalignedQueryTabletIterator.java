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
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Reads one non-aligned device by merging the selected series at row level. A row is emitted once
 * per timestamp with nulls for the series that have no point at that timestamp, which is the
 * contract of the old {@code TsFileReader.query} path for non-aligned devices.
 *
 * <p>The merge keeps one decoded batch per series and copies typed values directly into the output
 * tablet. It deliberately avoids a temporary tablet or a boxed value per row: a non-aligned device
 * with many series would otherwise allocate millions of tiny objects.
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
  private final List<RowCursor> allCursors = new ArrayList<>();
  private RowCursor[] cursors;
  private boolean[] present;
  private boolean initialized;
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
    this.present = new boolean[this.measurements.size()];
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
      initialize();
      for (final RowCursor cursor : cursors) {
        if (cursor.active) {
          return true;
        }
      }
      closed = true;
      return false;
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
      final Tablet tablet = new Tablet(deviceIdString, schemas, MAX_TABLET_ROWS);
      while (tablet.getRowSize() < tablet.getMaxRowNumber()) {
        if (copyEqualTimestamps(tablet)) {
          continue;
        }
        long timestamp = Long.MAX_VALUE;
        for (final RowCursor cursor : cursors) {
          if (cursor.active && cursor.timestamp < timestamp) {
            timestamp = cursor.timestamp;
          }
        }
        if (timestamp == Long.MAX_VALUE) {
          break;
        }

        Arrays.fill(present, false);
        for (final RowCursor cursor : cursors) {
          if (!cursor.active || cursor.timestamp != timestamp) {
            continue;
          }
          if (!cursor.isNull()) {
            present[cursor.fieldIndex] = true;
            cursor.copyValue(tablet, tablet.getRowSize(), cursor.batchIndex - 1);
          }
          if (!cursor.advance()) {
            cursor.active = false;
          }
        }

        boolean anyPresent = false;
        for (final boolean value : present) {
          anyPresent |= value;
        }
        if (!anyPresent) {
          continue;
        }

        final int rowIndex = tablet.getRowSize();
        tablet.getTimestamps()[rowIndex] = timestamp;
        for (int field = 0; field < measurements.size(); ++field) {
          if (!present[field]) {
            PipeTabletUtils.markNullValue(tablet, rowIndex, field);
          }
        }
        tablet.setRowSize(rowIndex + 1);
      }

      PipeTabletUtils.compactBitMaps(tablet);
      final Pair<Integer, Integer> rowCountAndMemorySize =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
              dataTypes, 0, 0, tablet.getMaxRowNumber(), tablet.getMaxRowNumber());
      if (allocatedBlockForTablet.getMemoryUsageInBytes() < rowCountAndMemorySize.getRight()) {
        allocatedBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
      }
      return tablet;
    } catch (final IOException e) {
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_BUILD_TABLET, e);
    }
  }

  /**
   * Fast path for the common case where every selected series has the same timestamps in the
   * current decoded batch. It copies whole batches column by column instead of running the per-row
   * merge, which is the dominant cost when only one or two columns are selected.
   */
  private boolean copyEqualTimestamps(final Tablet tablet) {
    final int capacity = tablet.getMaxRowNumber() - tablet.getRowSize();
    if (capacity <= 0 || cursors.length == 0) {
      return false;
    }
    int count = capacity;
    for (final RowCursor cursor : cursors) {
      if (!cursor.active) {
        return false;
      }
      count = Math.min(count, cursor.batchTablet.getRowSize() - cursor.batchIndex);
    }
    if (count <= 0) {
      return false;
    }

    final long[] firstTimes = cursors[0].batchTablet.getTimestamps();
    final int firstIndex = cursors[0].batchIndex;
    for (int row = 0; row < count; ++row) {
      final long timestamp = firstTimes[firstIndex + row];
      for (final RowCursor cursor : cursors) {
        if (cursor.batchTablet.getTimestamp(cursor.batchIndex + row) != timestamp) {
          return false;
        }
      }
    }

    final int outputIndex = tablet.getRowSize();
    System.arraycopy(firstTimes, firstIndex, tablet.getTimestamps(), outputIndex, count);
    for (final RowCursor cursor : cursors) {
      if (cursor.hasNullsInRange(count)) {
        // A null run must be marked row by row; the common dense batch takes the array copy below.
        for (int row = 0; row < count; ++row) {
          final int batchRow = cursor.batchIndex + row;
          if (cursor.batchTablet.isNull(batchRow, 0)) {
            PipeTabletUtils.markNullValue(tablet, outputIndex + row, cursor.fieldIndex);
          } else {
            cursor.copyValue(tablet, outputIndex + row, batchRow);
          }
        }
      } else {
        cursor.copyValues(tablet, outputIndex, count);
      }
      cursor.batchIndex += count;
    }
    tablet.setRowSize(outputIndex + count);
    return true;
  }

  private void initialize() throws IOException {
    if (initialized) {
      return;
    }
    initialized = true;
    final boolean hasMods = modificationMap != null && !modificationMap.isEmpty();
    cursors = new RowCursor[measurements.size()];
    for (int field = 0; field < measurements.size(); ++field) {
      final String measurement = measurements.get(field);
      final List<ChunkMetadata> chunks =
          fileReader.getChunkMetadataList(deviceId, measurement, false);
      final ModsOperationUtil.ModsInfo modsInfo =
          hasMods
              ? ModsOperationUtil.initializeMeasurementMods(
                      deviceId, Collections.singletonList(measurement), modificationMap, false)
                  .get(0)
              : null;
      final RowCursor cursor =
          new RowCursor(field, measurement, dataTypes.get(field), chunks, hasMods, modsInfo);
      allCursors.add(cursor);
      cursors[field] = cursor;
      cursor.active = cursor.advance();
    }
  }

  @Override
  public void close() {
    closed = true;
    for (final RowCursor cursor : allCursors) {
      cursor.close();
    }
    allCursors.clear();
  }

  private final class RowCursor {
    private final int fieldIndex;
    private final String measurement;
    private final TSDataType dataType;
    private final List<ChunkMetadata> chunks;
    private final boolean hasMods;
    private final ModsOperationUtil.ModsInfo modsInfo;
    private final Tablet batchTablet;
    private Object batchValues;
    private int batchIndex;
    private int chunkIndex;
    private SeriesChunkDirectTabletReader reader;
    private long timestamp;
    private boolean rowNull;
    private boolean active;

    private RowCursor(
        final int fieldIndex,
        final String measurement,
        final TSDataType dataType,
        final List<ChunkMetadata> chunks,
        final boolean hasMods,
        final ModsOperationUtil.ModsInfo modsInfo) {
      this.fieldIndex = fieldIndex;
      this.measurement = measurement;
      this.dataType = dataType;
      this.chunks = chunks;
      this.hasMods = hasMods;
      this.modsInfo = modsInfo;
      this.batchTablet =
          new Tablet(
              deviceIdString, Collections.singletonList(schemas.get(fieldIndex)), MAX_TABLET_ROWS);
    }

    private boolean isNull() {
      return rowNull;
    }

    private boolean advance() throws IOException {
      while (true) {
        if (batchIndex < batchTablet.getRowSize()) {
          timestamp = batchTablet.getTimestamp(batchIndex);
          rowNull = batchTablet.isNull(batchIndex, 0);
          ++batchIndex;
          return true;
        }
        if (reader != null && reader.hasCurrentRow()) {
          batchTablet.reset();
          batchValues = null;
          reader.fillTablet(batchTablet, MAX_TABLET_ROWS);
          batchIndex = 0;
          if (batchTablet.getRowSize() > 0) {
            batchValues = batchTablet.getValues()[0];
            continue;
          }
        }
        if (reader != null && reader.hasNextPage() && reader.loadNextPage()) {
          continue;
        }
        closeReader();
        while (chunkIndex < chunks.size()) {
          final ChunkMetadata chunkMetadata = chunks.get(chunkIndex++);
          if (chunkMetadata == null
              || chunkMetadata.getEndTime() < startTime
              || chunkMetadata.getStartTime() > endTime) {
            continue;
          }
          final Chunk chunk = fileReader.readMemChunk(chunkMetadata);
          reader =
              new SeriesChunkDirectTabletReader(
                  chunk, dataType, startTime, endTime, hasMods, modsInfo, false);
          break;
        }
        if (reader == null) {
          return false;
        }
      }
    }

    private boolean hasNullsInRange(final int count) {
      final org.apache.tsfile.utils.BitMap[] bitMaps = batchTablet.getBitMaps();
      return bitMaps != null
          && bitMaps[0] != null
          && !bitMaps[0].isRangeNoneMarked(batchIndex, batchIndex + count);
    }

    private void copyValues(final Tablet tablet, final int outputIndex, final int count) {
      final Object destination = tablet.getValues()[fieldIndex];
      final int sourceIndex = batchIndex;
      switch (dataType) {
        case INT64:
        case TIMESTAMP:
          System.arraycopy(
              (long[]) batchValues, sourceIndex, (long[]) destination, outputIndex, count);
          break;
        case INT32:
          System.arraycopy(
              (int[]) batchValues, sourceIndex, (int[]) destination, outputIndex, count);
          break;
        case FLOAT:
          System.arraycopy(
              (float[]) batchValues, sourceIndex, (float[]) destination, outputIndex, count);
          break;
        case DOUBLE:
          System.arraycopy(
              (double[]) batchValues, sourceIndex, (double[]) destination, outputIndex, count);
          break;
        case BOOLEAN:
          System.arraycopy(
              (boolean[]) batchValues, sourceIndex, (boolean[]) destination, outputIndex, count);
          break;
        case TEXT:
        case STRING:
        case BLOB:
        case OBJECT:
          System.arraycopy(
              (Binary[]) batchValues, sourceIndex, (Binary[]) destination, outputIndex, count);
          break;
        case DATE:
          System.arraycopy(
              (LocalDate[]) batchValues,
              sourceIndex,
              (LocalDate[]) destination,
              outputIndex,
              count);
          break;
        default:
          throw new UnsupportedOperationException(
              "Unsupported non-aligned query data type: " + dataType);
      }
    }

    private void copyValue(final Tablet tablet, final int rowIndex, final int batchRow) {
      final Object[] outValues = tablet.getValues();
      switch (dataType) {
        case INT64:
        case TIMESTAMP:
          ((long[]) outValues[fieldIndex])[rowIndex] = ((long[]) batchValues)[batchRow];
          break;
        case INT32:
          ((int[]) outValues[fieldIndex])[rowIndex] = ((int[]) batchValues)[batchRow];
          break;
        case FLOAT:
          ((float[]) outValues[fieldIndex])[rowIndex] = ((float[]) batchValues)[batchRow];
          break;
        case DOUBLE:
          ((double[]) outValues[fieldIndex])[rowIndex] = ((double[]) batchValues)[batchRow];
          break;
        case BOOLEAN:
          ((boolean[]) outValues[fieldIndex])[rowIndex] = ((boolean[]) batchValues)[batchRow];
          break;
        case TEXT:
        case STRING:
        case BLOB:
        case OBJECT:
          ((Binary[]) outValues[fieldIndex])[rowIndex] = ((Binary[]) batchValues)[batchRow];
          break;
        case DATE:
          ((LocalDate[]) outValues[fieldIndex])[rowIndex] = ((LocalDate[]) batchValues)[batchRow];
          break;
        default:
          throw new UnsupportedOperationException(
              "Unsupported non-aligned query data type: " + dataType);
      }
    }

    private void closeReader() {
      if (reader != null) {
        reader.close();
        reader = null;
      }
    }

    private void close() {
      closeReader();
    }
  }
}
