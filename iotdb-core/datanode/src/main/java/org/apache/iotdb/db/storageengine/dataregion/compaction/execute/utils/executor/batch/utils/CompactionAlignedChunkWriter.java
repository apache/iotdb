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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils;

import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.BatchCompactionCannotAlignedException;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.util.ArrayList;
import java.util.List;

/** Aligned chunk writer for compaction pages. */
public class CompactionAlignedChunkWriter extends AlignedChunkWriterImpl {
  // Limit threshold-check overhead while bounding how far a batch can cross a page-size limit.
  private static final int MAX_BATCH_POINT_COUNT = 64;

  // Bound the shared mask to 64 KiB even when the page point limit is set to Integer.MAX_VALUE.
  private static final int MAX_SHARED_NULL_FLAGS = 64 * 1024;
  // ValuePageWriter only reads these flags, so all writers can share the same all-false array.
  private static final boolean[] NO_NULLS =
      new boolean
          [Math.min(
              TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage(),
              MAX_SHARED_NULL_FLAGS)];

  protected CompactionAlignedChunkWriter() {
    super();
  }

  public CompactionAlignedChunkWriter(
      IMeasurementSchema timeSchema,
      List<IMeasurementSchema> valueSchemaList,
      EncryptParameter encryptParameter) {
    super(timeSchema, valueSchemaList, encryptParameter);
  }

  protected CompactionAlignedChunkWriter(
      TimeChunkWriter timeChunkWriter,
      List<IMeasurementSchema> valueSchemaList,
      EncryptParameter encryptParameter) {
    super();
    this.timeChunkWriter = timeChunkWriter;
    this.encryptParam = encryptParameter;
    this.valueChunkWriterList = new ArrayList<>(valueSchemaList.size());
    for (IMeasurementSchema valueSchema : valueSchemaList) {
      valueChunkWriterList.add(
          new ValueChunkWriter(
              valueSchema.getMeasurementName(),
              valueSchema.getCompressor(),
              valueSchema.getType(),
              valueSchema.getEncodingType(),
              valueSchema.getValueEncoder(),
              encryptParameter));
    }
    this.valueIndex = 0;
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  /**
   * Writes the first {@code pointCount} rows in bounded batches. A null column represents a missing
   * value page and contributes one null per timestamp.
   */
  public void writeBatches(long[] timestamps, Column[] valueColumns, int pointCount) {
    ColumnBatchWriter[] columnWriters = prepareColumnWriters(timestamps, valueColumns, pointCount);
    // Row-wise writes inherited from AlignedChunkWriterImpl do not update this cached capacity.
    remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
    int offset = 0;
    while (offset < pointCount) {
      int batchSize = Math.min(MAX_BATCH_POINT_COUNT, pointCount - offset);
      if (remainingPointsNumber < batchSize) {
        batchSize = (int) remainingPointsNumber;
      }
      batchSize = getMaximumPointCountInOutputPage(timestamps, offset, batchSize, pointCount);
      if (batchSize <= 0) {
        throw new IllegalStateException(
            StorageEngineMessages
                .EXCEPTION_THE_CURRENT_ALIGNED_OUTPUT_PAGE_HAS_NO_REMAINING_POINTS_0B41EFF8);
      }

      for (ColumnBatchWriter columnWriter : columnWriters) {
        columnWriter.write(batchSize, offset);
      }
      super.write(timestamps, batchSize, offset);
      offset += batchSize;
    }
  }

  private ColumnBatchWriter[] prepareColumnWriters(
      long[] timestamps, Column[] columns, int pointCount) {
    ColumnBatchWriter[] writers = new ColumnBatchWriter[columns.length];
    boolean[] noNulls = NO_NULLS;
    for (int i = 0; i < columns.length; i++) {
      Column column = columns[i];
      ValueChunkWriter writer = valueChunkWriterList.get(i);
      // Filtering can leave a present page with only nulls, encoded as a single repeated null.
      if (column == null || (column instanceof RunLengthEncodedColumn && column.isNull(0))) {
        writers[i] = (batchSize, offset) -> writer.writeNull(batchSize);
        continue;
      }

      boolean[] isNull;
      if (column.mayHaveNull()) {
        isNull = column.isNull();
        if (isNull.length != column.getPositionCount()) {
          // A nullable view shares both arrays with its parent. Rebase them together.
          column = column.getRegionCopy(0, pointCount);
          isNull = column.isNull();
        }
      } else {
        // Batch offsets refer to the input page, which may have been written with a larger limit.
        if (pointCount > noNulls.length) {
          noNulls = new boolean[pointCount];
        }
        isNull = noNulls;
      }
      writers[i] = createColumnWriter(writer, timestamps, column, isNull);
    }
    return writers;
  }

  private static ColumnBatchWriter createColumnWriter(
      ValueChunkWriter writer, long[] timestamps, Column column, boolean[] isNull) {
    // TsFile exposes the backing array but not the offset of a region. A full-length array
    // starts at zero. Only a view or an overallocated column needs a compact copy.
    int count = column.getPositionCount();
    return switch (writer.getDataType()) {
      case BOOLEAN -> {
        boolean[] array = column.getBooleans();
        boolean[] values =
            array.length == count ? array : column.getRegionCopy(0, count).getBooleans();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case INT32, DATE -> {
        int[] array = column.getInts();
        int[] values = array.length == count ? array : column.getRegionCopy(0, count).getInts();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case INT64, TIMESTAMP -> {
        long[] array = column.getLongs();
        long[] values = array.length == count ? array : column.getRegionCopy(0, count).getLongs();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case FLOAT -> {
        float[] array = column.getFloats();
        float[] values = array.length == count ? array : column.getRegionCopy(0, count).getFloats();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case DOUBLE -> {
        double[] array = column.getDoubles();
        double[] values =
            array.length == count ? array : column.getRegionCopy(0, count).getDoubles();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case TEXT, STRING, BLOB, OBJECT -> {
        Binary[] array = column.getBinaries();
        Binary[] values =
            array.length == count ? array : column.getRegionCopy(0, count).getBinaries();
        yield (batchSize, offset) -> writer.write(timestamps, values, isNull, batchSize, offset);
      }
      case VECTOR, UNKNOWN ->
          throw new UnsupportedOperationException(
              String.format(
                  StorageEngineMessages.STORAGE_EXCEPTION_UNSUPPORTED_DATA_TYPE_S_D16A1E9A,
                  writer.getDataType()));
    };
  }

  @FunctionalInterface
  private interface ColumnBatchWriter {
    void write(int batchSize, int offset);
  }

  protected int getMaximumPointCountInOutputPage(
      long[] timestamps, int offset, int maxPointCount, int inputPointCount) {
    return maxPointCount;
  }

  protected BatchCompactionCannotAlignedException alignmentException(
      long timestamp, CompactChunkPlan plan, int pageIndex) {
    TimeStatistics statistics = new TimeStatistics();
    statistics.update(timestamp);
    return new BatchCompactionCannotAlignedException(statistics, plan, pageIndex);
  }
}
