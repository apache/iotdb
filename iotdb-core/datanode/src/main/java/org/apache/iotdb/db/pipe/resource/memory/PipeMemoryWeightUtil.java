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

package org.apache.iotdb.db.pipe.resource.memory;

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.row.PipeRow;
import org.apache.iotdb.db.utils.MemUtils;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_OBJECT_REF;
import static org.apache.tsfile.utils.RamUsageEstimator.alignObjectSize;

public class PipeMemoryWeightUtil {

  /** The size of a {@code Binary} value besides its bytes: the object and its array headers. */
  private static final int BINARY_VALUE_OVERHEAD = 40;

  /**
   * The size of the {@link java.time.LocalDate} that a date cell holds next to its reference in the
   * array of the tablet: the object header and the three int fields, padded to the object
   * alignment.
   */
  private static final int DATE_VALUE_OVERHEAD = 24;

  /** Estimates memory usage of a {@link Map}<{@link IDeviceID}, {@link Boolean}>. */
  public static long memoryOfIDeviceId2Bool(Map<IDeviceID, Boolean> map) {
    long usageInBytes = 0L;
    for (Map.Entry<IDeviceID, Boolean> entry : map.entrySet()) {
      usageInBytes = usageInBytes + entry.getKey().ramBytesUsed() + 1L;
    }
    return usageInBytes + 16L; // add the overhead of map
  }

  /** Estimates memory usage of a {@link Map}<{@link String}, {@link TSDataType}>. */
  public static long memoryOfStr2TSDataType(Map<String, TSDataType> map) {
    long usageInBytes = 0L;
    for (Map.Entry<String, TSDataType> entry : map.entrySet()) {
      usageInBytes = usageInBytes + MemUtils.getStringMem(entry.getKey()) + 4L;
    }
    return usageInBytes + 16L; // add the overhead of map
  }

  /** Estimates memory usage of a {@link Map}<{@link IDeviceID}, {@link List}<{@link String}>>. */
  public static long memoryOfIDeviceID2StrList(Map<IDeviceID, List<String>> map) {
    long usageInBytes = 0L;
    for (Map.Entry<IDeviceID, List<String>> entry : map.entrySet()) {
      usageInBytes += entry.getKey().ramBytesUsed();
      for (String str : entry.getValue()) {
        usageInBytes += MemUtils.getStringMem(str);
      }
    }
    return usageInBytes + 16L; // add the overhead of map
  }

  /**
   * Given a row of a tablet, calculate the row count and memory cost of the pipe tablet that will
   * be constructed according to config.
   *
   * @return left is the row count of tablet, right is the memory cost of tablet in bytes
   */
  public static Pair<Integer, Integer> calculateTabletRowCountAndMemory(RowRecord row) {
    int totalSizeInBytes = 0;

    // timestamp
    totalSizeInBytes += 8L;

    // values
    final List<Field> fields = row.getFields();
    int schemaCount = 0;
    if (fields != null) {
      schemaCount = fields.size();
      for (final Field field : fields) {
        if (field == null) {
          continue;
        }

        final TSDataType tsDataType = field.getDataType();
        if (tsDataType == null) {
          continue;
        }

        if (tsDataType.isBinary()) {
          final Binary binary = field.getBinaryV();
          totalSizeInBytes += binary == null ? 8 : binary.ramBytesUsed();
        } else {
          totalSizeInBytes +=
              roundUpToMultiple(
                  Type.fromTsDataType(tsDataType).getTsPrimitiveType().getSize() + 8, 8);
        }
      }
    }

    return calculateTabletRowCountAndMemoryBySize(
        totalSizeInBytes,
        schemaCount,
        PipeConfig.getInstance().getPipeDataStructureTabletRowSize());
  }

  /**
   * Given a BatchData, calculate the row count and memory cost of the pipe tablet that will be
   * constructed according to config.
   *
   * @return left is the row count of tablet, right is the memory cost of tablet in bytes
   */
  public static Pair<Integer, Integer> calculateTabletRowCountAndMemory(BatchData batchData) {
    int totalSizeInBytes = 0;
    int schemaCount = 0;

    // timestamp
    totalSizeInBytes += 8L;

    // values
    final TSDataType type = batchData.getDataType();
    if (type != null) {
      if (type == TSDataType.VECTOR && batchData.getVector() != null) {
        schemaCount = batchData.getVector().length;
        for (int i = 0; i < schemaCount; ++i) {
          final TsPrimitiveType primitiveType = batchData.getVector()[i];
          if (primitiveType == null || primitiveType.getDataType() == null) {
            continue;
          }

          if (primitiveType.getDataType().isBinary()) {
            final Binary binary = primitiveType.getBinary();
            totalSizeInBytes += binary == null ? 8 : binary.ramBytesUsed();
          } else {
            totalSizeInBytes += roundUpToMultiple(primitiveType.getSize() + 8, 8);
          }
        }
      } else {
        schemaCount = 1;
        if (type.isBinary()) {
          final Binary binary = batchData.getBinary();
          totalSizeInBytes += binary == null ? 8 : binary.ramBytesUsed();
        } else {
          totalSizeInBytes +=
              roundUpToMultiple(Type.fromTsDataType(type).getTsPrimitiveType().getSize() + 8, 8);
        }
      }
    }

    return calculateTabletRowCountAndMemoryBySize(
        totalSizeInBytes, schemaCount, batchData.length());
  }

  /**
   * Given the page that is going to be decoded into a tablet, calculate the row count and memory
   * cost of the pipe tablet that will be constructed according to config.
   *
   * @param dataTypeList the data types of the columns of the tablet, the device id columns first
   * @param deviceIdSize the number of device id columns, whose values are shared by the rows
   * @param binaryValueBytes the uncompressed size of the variable length values of the page, which
   *     is the only sample of their size that is available before they are decoded
   * @param pageRowCount the number of rows the page holds
   * @param inputNum the number of rows that are available for the tablet
   * @return left is the row count of tablet, right is the memory cost of tablet in bytes
   */
  public static Pair<Integer, Integer> calculateTabletRowCountAndMemory(
      final List<TSDataType> dataTypeList,
      final int deviceIdSize,
      final long binaryValueBytes,
      final int pageRowCount,
      final int inputNum) {
    long totalSizeInBytes = 0;

    // The timestamp of a row is one slot of the long array, the null bits are added per schema in
    // calculateTabletRowCountAndMemoryBySize
    totalSizeInBytes += 8;

    // values
    final int schemaCount = dataTypeList == null ? 0 : dataTypeList.size();
    int binaryColumnCount = 0;
    for (int i = 0; i < schemaCount; ++i) {
      final TSDataType dataType = dataTypeList.get(i);
      if (dataType == null) {
        continue;
      }

      if (i < deviceIdSize) {
        // A device id column holds the same reference in every row of the tablet
        totalSizeInBytes += 8;
      } else if (dataType.isBinary() || dataType == TSDataType.VARIANT) {
        // The size of a variable length value is unknown before it is decoded, so the average size
        // of the page is used. A page may hold nulls, hence the floor of one reference.
        ++binaryColumnCount;
      } else if (dataType == TSDataType.DATE) {
        // A date cell is a reference to a LocalDate in the array of the tablet, not a primitive
        // slot: the encoded int is not what the cell holds after it is decoded
        totalSizeInBytes += roundUpToMultiple(Long.BYTES, 8) + DATE_VALUE_OVERHEAD;
      } else {
        // A fixed size value is one slot of the typed array of the tablet: int[], float[] and
        // boolean[] hold one element per cell, so the encoded size is what the array costs. The
        // null of a cell is one bit of the bitmap of the tablet, which the row count below counts
        // once per schema, so it costs no per cell slack here
        totalSizeInBytes += Type.fromTsDataType(dataType).getTsPrimitiveType().getSize();
      }
    }
    if (binaryColumnCount > 0) {
      // binaryValueBytes already sums every binary column, so the average of one row is added once,
      // while the object overhead of a value is accounted per column
      final long averageBinaryBytes =
          pageRowCount > 0 ? Math.max(8L, binaryValueBytes / pageRowCount) : 8L;
      totalSizeInBytes +=
          Math.min(Integer.MAX_VALUE, averageBinaryBytes)
              + (long) binaryColumnCount * BINARY_VALUE_OVERHEAD;
    }

    return calculateTabletRowCountAndMemoryBySize(
        Math.min(Integer.MAX_VALUE, totalSizeInBytes), schemaCount, inputNum);
  }

  /**
   * Given a row of a tablet, calculate the row count and memory cost of the pipe tablet that will
   * be constructed according to config.
   *
   * @return left is the row count of tablet, right is the memory cost of tablet in bytes
   */
  public static Pair<Integer, Integer> calculateTabletRowCountAndMemory(PipeRow row) {
    return calculateTabletRowCountAndMemoryBySize(
        row.getCurrentRowSize(),
        row.size(),
        PipeConfig.getInstance().getPipeDataStructureTabletRowSize());
  }

  private static Pair<Integer, Integer> calculateTabletRowCountAndMemoryBySize(
      final long rowBytesUsed, final int schemaCount, final int inputNum) {
    if (rowBytesUsed <= 0) {
      return new Pair<>(1, 0);
    }

    final int configuredTabletRowSize =
        PipeConfig.getInstance().getPipeDataStructureTabletRowSize();
    final boolean hasTabletRowSizeLimit = configuredTabletRowSize > 0;
    final double inputSizeLimit =
        hasTabletRowSizeLimit && inputNum > 0
            ? 100 + inputNum * (double) rowBytesUsed * 1.2
            : Integer.MAX_VALUE;

    // Calculate row number according to the max size of a pipe tablet. "100" is the estimated size
    // of other data structures in a pipe tablet.
    // "*8" converts bytes to bits, because the bitmap size is 1 bit per schema.
    int sizeLimit =
        (int)
            Math.min(
                IoTDBDescriptor.getInstance().getConfig().getPipeDataStructureTabletSizeInBytes(),
                Math.min(Integer.MAX_VALUE, inputSizeLimit));

    // The operands can exceed the range of an int (a huge page or a huge tablet size limit), so the
    // row count is computed in long and only clamped when it is returned
    final long rowNumberInLong = 8L * (sizeLimit - 100L) / (8L * rowBytesUsed + schemaCount);
    int rowNumber = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, rowNumberInLong));

    // This means the row number is larger than the max row count of a pipe tablet.
    if (hasTabletRowSizeLimit && rowNumber > configuredTabletRowSize) {
      // Bound the row number, the memory cost is rowSize * rowNumber
      return new Pair<>(
          configuredTabletRowSize,
          (int) Math.min(Integer.MAX_VALUE, rowBytesUsed * configuredTabletRowSize));
    } else {
      return new Pair<>(rowNumber, sizeLimit);
    }
  }

  public static long calculateTabletSizeInBytes(final Tablet tablet) {
    return Objects.nonNull(tablet) ? tablet.ramBytesUsed() : 0L;
  }

  public static long calculateTableSchemaBytesUsed(TableSchema tableSchema) {
    long totalSizeInBytes = 0;

    final String tableName = tableSchema.getTableName();
    if (tableName != null) {
      totalSizeInBytes += tableName.length();
    }

    final List<IMeasurementSchema> measurementSchemas = tableSchema.getColumnSchemas();
    if (measurementSchemas != null) {
      totalSizeInBytes +=
          NUM_BYTES_ARRAY_HEADER + (long) NUM_BYTES_OBJECT_REF * measurementSchemas.size();
      for (IMeasurementSchema measurementSchema : measurementSchemas) {
        totalSizeInBytes +=
            InsertNodeMemoryEstimator.sizeOfMeasurementSchema(
                (MeasurementSchema) measurementSchema);
      }
    }

    final List<ColumnCategory> categories = tableSchema.getColumnTypes();
    if (categories != null) {
      totalSizeInBytes +=
          alignObjectSize(
              (long) NUM_BYTES_ARRAY_HEADER
                  + (long) NUM_BYTES_OBJECT_REF * (long) categories.size());
    }

    return totalSizeInBytes;
  }

  public static long calculateBatchDataRamBytesUsed(BatchData batchData) {
    long totalSizeInBytes = 0;

    // timestamp
    totalSizeInBytes += 8;

    // values
    final TSDataType type = batchData.getDataType();
    if (type != null) {
      if (type == TSDataType.VECTOR && batchData.getVector() != null) {
        for (int i = 0; i < batchData.getVector().length; ++i) {
          final TsPrimitiveType primitiveType = batchData.getVector()[i];
          if (primitiveType == null || primitiveType.getDataType() == null) {
            continue;
          }
          // consider variable references (plus 8) and memory alignment (round up to 8)
          totalSizeInBytes += roundUpToMultiple(primitiveType.getSize() + 8, 8);
        }
      } else {
        if (type.isBinary()) {
          final Binary binary = batchData.getBinary();
          // refer to org.apache.tsfile.utils.TsPrimitiveType.TsBinary.getSize
          totalSizeInBytes +=
              roundUpToMultiple((binary == null ? 8 : binary.getLength() + 8) + 8, 8);
        } else {
          totalSizeInBytes +=
              roundUpToMultiple(Type.fromTsDataType(type).getTsPrimitiveType().getSize() + 8, 8);
        }
      }
    }

    return batchData.length() * totalSizeInBytes;
  }

  public static long calculateChunkRamBytesUsed(Chunk chunk) {
    return chunk != null ? chunk.getRetainedSizeInBytes() : 0L;
  }

  public static long calculateAlignedChunkMetaBytesUsed(
      AbstractAlignedChunkMetadata alignedChunkMetadata) {
    if (alignedChunkMetadata == null) {
      return 0L;
    }

    final ChunkMetadata timeChunkMetadata =
        (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata();
    final List<IChunkMetadata> valueChunkMetadataList =
        alignedChunkMetadata.getValueChunkMetadataList();

    long size = timeChunkMetadata != null ? timeChunkMetadata.getRetainedSizeInBytes() : 0;
    if (valueChunkMetadataList != null && !valueChunkMetadataList.isEmpty()) {
      for (IChunkMetadata valueChunkMetadata : valueChunkMetadataList) {
        if (valueChunkMetadata != null) {
          size += ((ChunkMetadata) valueChunkMetadata).getRetainedSizeInBytes();
        }
      }
    }

    return size;
  }

  /**
   * Rounds up the given integer num to the nearest multiple of n.
   *
   * @param num The integer to be rounded up.
   * @param n The specified multiple.
   * @return The nearest multiple of n greater than or equal to num.
   */
  private static int roundUpToMultiple(int num, int n) {
    if (n == 0) {
      throw new IllegalArgumentException(DataNodePipeMessages.THE_MULTIPLE_N_MUST_BE_GREATER_THAN);
    }
    // Calculate the rounded up value to the nearest multiple of n
    return ((num + n - 1) / n) * n;
  }
}
