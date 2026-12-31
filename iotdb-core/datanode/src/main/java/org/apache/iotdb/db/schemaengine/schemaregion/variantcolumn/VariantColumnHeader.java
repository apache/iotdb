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

package org.apache.iotdb.db.schemaengine.schemaregion.variantcolumn;

import org.apache.iotdb.commons.schema.MemUsageUtil;
import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.schemaengine.rescon.MemSchemaRegionStatistics;

import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

public class VariantColumnHeader {

  public static final int NULL_VALUE = -1;

  // Header object + columnIndex HashMap + its default bucket array + freeColumnIndices BitSet +
  // its default long[1] words array. Resizes of the map and bitset are not tracked.
  private static final long HEADER_MEMORY =
      RamUsageEstimator.shallowSizeOfInstance(VariantColumnHeader.class)
          + RamUsageEstimator.shallowSizeOfInstance(HashMap.class)
          + RamUsageEstimator.sizeOfObjectArray(16)
          + RamUsageEstimator.shallowSizeOfInstance(BitSet.class)
          + RamUsageEstimator.sizeOfLongArray(1);

  private final String tableName;
  private final MemSchemaRegionStatistics regionStatistics;
  private final Map<String, Integer> columnIndex = new HashMap<>();
  private final BitSet freeColumnIndices = new BitSet();
  private int highWater = 0;

  VariantColumnHeader(final String tableName, final MemSchemaRegionStatistics regionStatistics) {
    this.tableName = tableName;
    this.regionStatistics = regionStatistics;
    requestMemory(HEADER_MEMORY);
  }

  int indexOf(String column) {
    Integer idx = columnIndex.get(column);
    return idx == null ? NULL_VALUE : idx;
  }

  int getOrAllocateIndex(String column) {
    Integer exist = columnIndex.get(column);
    if (exist != null) {
      return exist;
    }
    int slot = freeColumnIndices.nextSetBit(0);
    if (slot < 0) {
      slot = highWater++;
    } else {
      freeColumnIndices.clear(slot);
    }
    columnIndex.put(column, slot);
    requestMemory(columnMemory(column));
    return slot;
  }

  int removeColumn(String column) {
    Integer slot = columnIndex.remove(column);
    if (slot == null) {
      return NULL_VALUE;
    }
    releaseMemory(columnMemory(column));
    freeColumnIndices.set(slot);
    return slot;
  }

  // Release all memory accounted by this header when the table is dropped.
  void clear() {
    long memory = HEADER_MEMORY;
    for (final String columnName : columnIndex.keySet()) {
      memory += columnMemory(columnName);
    }
    columnIndex.clear();
    freeColumnIndices.clear();
    highWater = 0;
    releaseMemory(memory);
  }

  int highWater() {
    return highWater;
  }

  Map<String, Integer> getColumnIndexMap() {
    return columnIndex;
  }

  /**
   * Serialize highWater and every (column name, slot) pair. The free slot set is not written
   * because it is derivable: a slot is free iff it is below highWater and not occupied by any
   * column.
   */
  public int serialize(final OutputStream stream) throws IOException {
    int length = ReadWriteIOUtils.write(highWater, stream);
    length += ReadWriteIOUtils.write(columnIndex.size(), stream);
    for (final Map.Entry<String, Integer> entry : columnIndex.entrySet()) {
      length += ReadWriteIOUtils.write(entry.getKey(), stream);
      length += ReadWriteIOUtils.write(entry.getValue(), stream);
    }
    return length;
  }

  public void deserialize(final InputStream stream) throws IOException {
    final int deserializedHighWater = ReadWriteIOUtils.readInt(stream);
    final int columnCount = ReadWriteIOUtils.readInt(stream);
    columnIndex.clear();
    freeColumnIndices.clear();
    final boolean[] occupied = new boolean[deserializedHighWater];
    for (int i = 0; i < columnCount; i++) {
      final String columnName = ReadWriteIOUtils.readString(stream);
      final int slot = ReadWriteIOUtils.readInt(stream);
      if (slot < 0 || slot >= deserializedHighWater || occupied[slot]) {
        throw new IOException(
            String.format(
                DataNodeSchemaMessages
                    .EXCEPTION_INVALID_SLOT_ARG_OF_VARIANT_COLUMN_ARG_IN_SNAPSHOT_95D080AF,
                slot,
                columnName));
      }
      columnIndex.put(columnName, slot);
      occupied[slot] = true;
      requestMemory(columnMemory(columnName));
    }
    highWater = deserializedHighWater;
    for (int slot = 0; slot < deserializedHighWater; slot++) {
      if (!occupied[slot]) {
        freeColumnIndices.set(slot);
      }
    }
  }

  private static long columnMemory(final String columnName) {
    return RamUsageEstimator.SHALLOW_SIZE_OF_HASHMAP_ENTRY
        + MemUsageUtil.computeStringMemUsage(columnName);
  }

  private void requestMemory(final long size) {
    if (size <= 0 || regionStatistics == null) {
      return;
    }
    regionStatistics.requestMemory(size);
    regionStatistics.addTableVariantMemory(tableName, size);
  }

  private void releaseMemory(final long size) {
    if (size <= 0 || regionStatistics == null) {
      return;
    }
    regionStatistics.releaseMemory(size);
    regionStatistics.decreaseTableVariantMemory(tableName, size);
  }
}
