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

package org.apache.iotdb.db.utils;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.rpc.TSStatusCode;

import com.sun.management.HotSpotDiagnosticMXBean;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.BooleanDataPoint;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.record.datapoint.DoubleDataPoint;
import org.apache.tsfile.write.record.datapoint.FloatDataPoint;
import org.apache.tsfile.write.record.datapoint.IntDataPoint;
import org.apache.tsfile.write.record.datapoint.LongDataPoint;
import org.apache.tsfile.write.record.datapoint.StringDataPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.List;

// Notice : methods in this class may not be accurate.
public class MemUtils {

  private static final long FILE_INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(File.class);

  private static final long STRING_INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(String.class);
  private static final boolean COMPACT_STRINGS = usesCompactStrings();

  private static boolean usesCompactStrings() {
    try {
      HotSpotDiagnosticMXBean vm =
          ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      return vm != null && Boolean.parseBoolean(vm.getVMOption("CompactStrings").getValue());
    } catch (RuntimeException | NoClassDefFoundError unavailable) {
      // The two-byte estimate also works on VMs that do not expose the HotSpot option.
      return false;
    }
  }

  /** Heap occupied by a file path string and its backing array. */
  public static long getFilePathRamBytes(String path) {
    if (path == null || !COMPACT_STRINGS) {
      return RamUsageEstimator.sizeOf(path);
    }
    for (int i = 0; i < path.length(); i++) {
      if (path.charAt(i) > 0xff) {
        return RamUsageEstimator.sizeOf(path);
      }
    }
    return STRING_INSTANCE_SIZE + RamUsageEstimator.sizeOfByteArray(path.length());
  }

  /** Heap occupied by a file handle and its stored path. */
  public static long getFileRamBytes(File file) {
    return file == null ? 0 : FILE_INSTANCE_SIZE + getFilePathRamBytes(file.getPath());
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(MemUtils.class);

  private MemUtils() {}

  /**
   * Function for obtaining the value size. For text values, there are two conditions: 1. During
   * insertion, their size has already been added to memory. 2. During flushing, their size needs to
   * be calculated.
   */
  public static long getRecordSize(TSDataType dataType, Object value, boolean addingTextDataSize) {
    if (dataType.isBinary()) {
      return 8L
          + dataType.getDataTypeSize()
          + (addingTextDataSize ? getBinarySize((Binary) value) : 0);
    }
    return 8L + dataType.getDataTypeSize();
  }

  /**
   * Function for obtaining the value size. For text values, their size has already been added to
   * memory before insertion
   */
  public static long getRowRecordSize(List<TSDataType> dataTypes, Object[] value) {
    return getRowRecordSize(dataTypes, value, null);
  }

  public static long getRowRecordSize(
      List<TSDataType> dataTypes, Object[] value, TsTableColumnCategory[] columnCategories) {
    // dataTypes contains only non-null FIELD types, in the same order as non-null FIELD values.
    if (dataTypes == null) {
      return 0L;
    }
    int dataTypeIndex = 0;
    long memSize = 0L;
    for (int i = 0; value != null && i < value.length && dataTypeIndex < dataTypes.size(); i++) {
      if (value[i] == null || !isFieldColumn(columnCategories, i)) {
        continue;
      }
      memSize += getRecordSize(dataTypes.get(dataTypeIndex++), value[i], false);
    }
    return memSize;
  }

  /**
   * Function for obtaining the value size. For text values, their size has already been added to
   * memory before insertion
   */
  public static long getAlignedRowRecordSize(
      List<TSDataType> dataTypes, Object[] value, TsTableColumnCategory[] columnCategories) {
    // dataTypes contains only non-null FIELD types, in the same order as non-null FIELD values.
    if (dataTypes == null) {
      return 8L + 4L;
    }
    // time and index size
    long memSize = 8L + 4L;
    int dataTypeIndex = 0;
    for (int i = 0; value != null && i < value.length && dataTypeIndex < dataTypes.size(); i++) {
      if (value[i] == null || !isFieldColumn(columnCategories, i)) {
        continue;
      }
      TSDataType dataType = dataTypes.get(dataTypeIndex++);
      if (!dataType.isBinary()) {
        memSize += dataType.getDataTypeSize();
      }
    }
    return memSize;
  }

  public static long getBinarySize(Binary value) {
    int length = value.getLength();
    if (length < 0) {
      return RamUsageEstimator.NUM_BYTES_OBJECT_HEADER;
    }
    // Same value RamUsageEstimator.sizeOf(value.getValues()) returns, without materializing the
    // backing array when the Binary is a view over a larger buffer.
    return RamUsageEstimator.NUM_BYTES_OBJECT_HEADER
        + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length);
  }

  public static long getBinaryColumnSize(Binary[] column, int start, int end, TSStatus[] results) {
    return getBinaryColumnSize(column, start, end, results, null);
  }

  public static long getBinaryColumnSize(
      Binary[] column, int start, int end, TSStatus[] results, BitMap bitMap) {
    if (column == null || start >= end) {
      return 0;
    }
    if (results == null) {
      if (bitMap == null || !bitMap.isRangeAnyMarked(start, end - start)) {
        return getBinaryColumnSizeWithoutNulls(column, start, end);
      }
      return getBinaryColumnSizeWithBitmap(column, start, end, bitMap.getByteArray());
    }
    long memSize = 0;
    byte[] bits = bitMap == null ? null : bitMap.getByteArray();
    for (int i = start; i < end; i++) {
      boolean isNull = bits != null && (bits[i >>> 3] & (1 << (i & 7))) != 0;
      boolean isFailed =
          results[i] != null && results[i].code != TSStatusCode.SUCCESS_STATUS.getStatusCode();
      if (!isNull && !isFailed && column[i] != null) {
        memSize += getBinarySize(column[i]);
      }
    }
    return memSize;
  }

  private static long getBinaryColumnSizeWithoutNulls(Binary[] column, int start, int end) {
    long memSize = 0;
    for (int i = start; i < end; i++) {
      Binary value = column[i];
      if (value != null) {
        memSize += getBinarySize(value);
      }
    }
    return memSize;
  }

  /**
   * Sums the size of the values whose bit is not marked in {@code [start, end)}. The bitmap is
   * walked byte by byte and only unmarked positions are read, so marked cells cost no row visit and
   * no virtual {@code isMarked} call.
   */
  private static long getBinaryColumnSizeWithBitmap(
      Binary[] column, int start, int end, byte[] bits) {
    long memSize = 0;
    int rowIndex = start;
    while (rowIndex < end) {
      int byteIndex = rowIndex >>> 3;
      int byteStart = byteIndex << 3;
      int byteValue = bits[byteIndex] & 0xFF;
      int from = rowIndex - byteStart;
      int to = Math.min(byteStart + Byte.SIZE, end);
      int mask = ((1 << (to - from)) - 1) << from;
      int unmarked = (~byteValue) & mask & 0xFF;
      while (unmarked != 0) {
        int bit = Integer.numberOfTrailingZeros(unmarked);
        Binary value = column[byteStart + bit];
        if (value != null) {
          memSize += getBinarySize(value);
        }
        unmarked &= unmarked - 1;
      }
      rowIndex = to;
    }
    return memSize;
  }

  /**
   * Function for obtaining the value size. For text values, their size has already been added to
   * memory before insertion
   */
  public static long getTabletSize(InsertTabletNode insertTabletNode, int start, int end) {
    if (start >= end) {
      return 0L;
    }
    long memSize = 0;
    for (int i = 0;
        insertTabletNode.getMeasurements() != null && i < insertTabletNode.getMeasurements().length;
        i++) {
      if (!isWritableTabletMeasurement(insertTabletNode, i)) {
        continue;
      }
      BitMap bitMap =
          insertTabletNode.getBitMaps() == null || i >= insertTabletNode.getBitMaps().length
              ? null
              : insertTabletNode.getBitMaps()[i];
      TSDataType dataType = insertTabletNode.getDataTypes()[i];
      for (int rowIndex = start; rowIndex < end; rowIndex++) {
        if (bitMap == null || !bitMap.isMarked(rowIndex)) {
          memSize += Long.BYTES + dataType.getDataTypeSize();
        }
      }
    }
    return memSize;
  }

  private static boolean isWritableTabletMeasurement(InsertTabletNode insertTabletNode, int index) {
    return insertTabletNode.getMeasurements() != null
        && index >= 0
        && index < insertTabletNode.getMeasurements().length
        && insertTabletNode.getMeasurements()[index] != null
        && insertTabletNode.getColumns() != null
        && index < insertTabletNode.getColumns().length
        && insertTabletNode.getColumns()[index] != null
        && insertTabletNode.getDataTypes() != null
        && index < insertTabletNode.getDataTypes().length
        && insertTabletNode.getDataTypes()[index] != null
        && insertTabletNode.getMeasurementSchemas() != null
        && index < insertTabletNode.getMeasurementSchemas().length
        && insertTabletNode.getMeasurementSchemas()[index] != null
        && isFieldColumn(insertTabletNode.getColumnCategories(), index);
  }

  private static boolean isFieldColumn(TsTableColumnCategory[] columnCategories, int columnIndex) {
    return columnCategories == null
        || columnIndex >= 0
            && columnIndex < columnCategories.length
            && columnCategories[columnIndex] == TsTableColumnCategory.FIELD;
  }

  /** Calculate how much memory will be used if the given record is written to sequence file. */
  public static long getTsRecordMem(TSRecord tsRecord) {
    long memUsed = 8; // time
    memUsed += 8; // deviceId reference
    memUsed += tsRecord.deviceId.ramBytesUsed();
    for (DataPoint dataPoint : tsRecord.dataPointList) {
      memUsed += 8; // dataPoint reference
      memUsed += getDataPointMem(dataPoint);
    }
    return memUsed;
  }

  /** Function for getting the memory size of the given string. */
  public static long getStringMem(String str) {
    // wide char (2 bytes each) and 64B String overhead
    return str.length() * 2L + 64L;
  }

  /** Function for getting the memory size of the given data point. */
  public static long getDataPointMem(DataPoint dataPoint) {
    // type reference
    long memUsed = 8;
    // measurementId and its reference
    memUsed += getStringMem(dataPoint.getMeasurementId());
    memUsed += 8;

    if (dataPoint instanceof FloatDataPoint) {
      memUsed += 4;
    } else if (dataPoint instanceof IntDataPoint) {
      memUsed += 4;
    } else if (dataPoint instanceof BooleanDataPoint) {
      memUsed += 1;
    } else if (dataPoint instanceof DoubleDataPoint) {
      memUsed += 8;
    } else if (dataPoint instanceof LongDataPoint) {
      memUsed += 8;
    } else if (dataPoint instanceof StringDataPoint) {
      StringDataPoint stringDataPoint = (StringDataPoint) dataPoint;
      memUsed += 8 + 20; // array reference and array overhead
      memUsed += ((Binary) stringDataPoint.getValue()).getLength();
      // encoding string reference and its memory
      memUsed += 8;
      memUsed += getStringMem(TSFileConfig.STRING_ENCODING);
    } else {
      LOGGER.error(DataNodeMiscMessages.UNSUPPORTED_DATA_POINT_TYPE);
    }

    return memUsed;
  }

  /** Function for converting the byte count result to readable string. */
  public static String bytesCntToStr(long inputCnt) {
    long cnt = inputCnt;
    long gbs = cnt / IoTDBConstant.GB;
    cnt = cnt % IoTDBConstant.GB;
    long mbs = cnt / IoTDBConstant.MB;
    cnt = cnt % IoTDBConstant.MB;
    long kbs = cnt / IoTDBConstant.KB;
    cnt = cnt % IoTDBConstant.KB;
    return gbs + " GB " + mbs + " MB " + kbs + " KB " + cnt + " B";
  }

  public static long strToBytesCnt(String str) {
    if (str == null || str.isEmpty()) {
      return 0;
    }
    str = str.toLowerCase();
    if (!str.endsWith("b")) {
      str += "b";
    }
    long unit = 1;
    if (str.endsWith("kb")) {
      unit = IoTDBConstant.KB;
    } else if (str.endsWith("mb")) {
      unit = IoTDBConstant.MB;
    } else if (str.endsWith("gb")) {
      unit = IoTDBConstant.GB;
    }
    str = str.replaceAll("\\D", "");
    return Long.parseLong(str) * unit;
  }
}
