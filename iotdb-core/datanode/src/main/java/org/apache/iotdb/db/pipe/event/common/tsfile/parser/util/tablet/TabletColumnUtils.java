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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.record.Tablet;

import java.util.Arrays;
import java.util.List;

/** Tablet column null-marking and constant tag-column filling helpers. */
public final class TabletColumnUtils {

  private TabletColumnUtils() {}

  /** Encodes the tag segments of a table-model device ID once per device. */
  public static Binary[] encodeDeviceTags(final IDeviceID deviceID, final int deviceIdSize) {
    final Binary[] encoded = new Binary[Math.max(0, deviceIdSize)];
    if (deviceIdSize <= 0 || deviceID == null) {
      return encoded;
    }
    final Object[] segments = deviceID.getSegments();
    final int limit = Math.min(segments.length - 1, deviceIdSize);
    for (int col = 0; col < limit; ++col) {
      final Object segment = segments[col + 1];
      encoded[col] =
          segment == null ? null : new Binary(segment.toString(), TSFileConfig.STRING_CHARSET);
    }
    return encoded;
  }

  /** Bulk-fills pre-encoded tag columns for the filled rows of a table-model tablet. */
  public static void fillEncodedDeviceTags(
      final Tablet tablet, final Binary[] encodedTags, final int rowCount) {
    if (rowCount <= 0 || encodedTags == null || encodedTags.length == 0) {
      return;
    }
    final Object[] tabletValues = tablet.getValues();
    for (int col = 0; col < encodedTags.length; ++col) {
      final Binary[] values = (Binary[]) tabletValues[col];
      final Binary tagValue = encodedTags[col];
      if (tagValue == null) {
        Arrays.fill(values, 0, rowCount, Binary.EMPTY_VALUE);
        nullMarks(tablet, col).markRange(0, rowCount);
      } else {
        Arrays.fill(values, 0, rowCount, tagValue);
      }
    }
  }

  /** Fills the device id columns once, because every row of a tablet has the same device id. */
  public static void fillDeviceIdColumns(
      final IDeviceID deviceID,
      final Tablet tablet,
      final List<TSDataType> dataTypeList,
      final int deviceIdSize) {
    final int maxRows = tablet.getMaxRowNumber();
    if (maxRows <= 0 || deviceIdSize <= 0) {
      return;
    }
    final Object[] segments = deviceID.getSegments();
    int segmentIndex = 1;
    for (int totalSegments = segments.length;
        segmentIndex < totalSegments && segmentIndex <= deviceIdSize;
        ++segmentIndex) {
      fillDeviceIdColumn(
          tablet,
          dataTypeList,
          segmentIndex - 1,
          segments[segmentIndex] == null ? null : segments[segmentIndex].toString(),
          maxRows);
    }
    for (; segmentIndex <= deviceIdSize; ++segmentIndex) {
      fillDeviceIdColumn(tablet, dataTypeList, segmentIndex - 1, null, maxRows);
    }
  }

  private static void fillDeviceIdColumn(
      final Tablet tablet,
      final List<TSDataType> dataTypeList,
      final int columnIndex,
      final String segment,
      final int maxRows) {
    final Object columnValues = tablet.getValues()[columnIndex];
    final TSDataType dataType = dataTypeList.get(columnIndex);
    if (!(columnValues instanceof Object[])) {
      for (int rowIndex = 0; rowIndex < maxRows; ++rowIndex) {
        putDeviceIdCell(tablet, columnIndex, dataType, segment, rowIndex);
      }
      return;
    }

    final Object[] values = (Object[]) columnValues;
    if (segment == null) {
      if (values instanceof Binary[]) {
        Arrays.fill(values, 0, maxRows, Binary.EMPTY_VALUE);
        nullMarks(tablet, columnIndex).markRange(0, maxRows);
      } else {
        for (int rowIndex = 0; rowIndex < maxRows; ++rowIndex) {
          putDeviceIdCell(tablet, columnIndex, dataType, null, rowIndex);
        }
      }
      return;
    }

    PipeTabletUtils.putValue(tablet, 0, columnIndex, dataType, segment);
    Arrays.fill(values, 0, maxRows, values[0]);
  }

  private static void putDeviceIdCell(
      final Tablet tablet,
      final int columnIndex,
      final TSDataType dataType,
      final String segment,
      final int rowIndex) {
    if (segment == null) {
      PipeTabletUtils.putValue(tablet, rowIndex, columnIndex, dataType, Binary.EMPTY_VALUE);
      PipeTabletUtils.markNullValue(tablet, rowIndex, columnIndex);
    } else {
      PipeTabletUtils.putValue(tablet, rowIndex, columnIndex, dataType, segment);
    }
  }

  static BitMap nullMarks(final Tablet tablet, final int columnIndex) {
    BitMap[] bitMaps = tablet.getBitMaps();
    if (bitMaps == null) {
      // Keep the Tablet in manual bitmap mode. setBitMaps marks it as imported, so setRowSize
      // would later mark every row null, including values that this reader has already written.
      tablet.initBitMaps();
      bitMaps = tablet.getBitMaps();
      // Preserve the sparse bitmap convention for columns without nulls.
      Arrays.fill(bitMaps, 0, columnIndex, null);
      Arrays.fill(bitMaps, columnIndex + 1, bitMaps.length, null);
    }
    if (bitMaps[columnIndex] == null) {
      bitMaps[columnIndex] = new BitMap(tablet.getMaxRowNumber());
    }
    return bitMaps[columnIndex];
  }

  static void markRangeNull(
      final Tablet tablet,
      final Object columnValues,
      final int columnIndex,
      final int rowIndex,
      final int count) {
    if (columnValues instanceof Binary[]) {
      Arrays.fill((Binary[]) columnValues, rowIndex, rowIndex + count, Binary.EMPTY_VALUE);
    } else if (columnValues instanceof VariantArray) {
      final VariantArray values = (VariantArray) columnValues;
      for (int i = rowIndex; i < rowIndex + count; ++i) {
        values.clear(i);
      }
    }
    nullMarks(tablet, columnIndex).markRange(rowIndex, count);
  }
}
