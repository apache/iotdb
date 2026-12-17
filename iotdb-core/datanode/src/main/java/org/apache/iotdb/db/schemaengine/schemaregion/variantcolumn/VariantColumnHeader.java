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
import org.apache.iotdb.db.schemaengine.rescon.MemSchemaRegionStatistics;

import org.apache.tsfile.utils.RamUsageEstimator;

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

  int highWater() {
    return highWater;
  }

  Map<String, Integer> getColumnIndexMap() {
    return columnIndex;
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
