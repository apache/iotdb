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

import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.schemaengine.rescon.MemSchemaRegionStatistics;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class VariantColumnStore implements IVariantColumnStore {

  // Version of the snapshot format. Written at the head of each snapshot so that the reader can
  // pick the matching deserialization logic when the serialized layout changes.
  public static final int SNAPSHOT_VERSION = 0;
  public static final int NULL_POINTER = -1;

  // outer map : tableName -> variant column info for the table
  // inner map:  columnName -> column index
  private Map<String, VariantColumnHeader> tableHeaderMap = new HashMap<>();
  private List<byte[]> variantColumnType = new ArrayList<>();

  private BitSet freeVariantColumnPointers = new BitSet(0);
  private int nextVariantColumnPointer;
  private final MemSchemaRegionStatistics regionStatistics;

  private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();

  public VariantColumnStore(MemSchemaRegionStatistics regionStatistics) {
    this.regionStatistics = regionStatistics;
  }

  @Override
  public int initDeviceVarColumn(
      String tableName, List<String> columnNames, List<TSDataType> typeList, int variantColumnNum) {
    readWriteLock.writeLock().lock();
    try {
      if (columnNames.isEmpty() || variantColumnNum < 0) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeSchemaMessages.VARIANT_COLUMN_INIT_INVALID_ARG_C302E653,
                tableName,
                variantColumnNum));
      }

      VariantColumnHeader columnHeader = tableHeaderMap.get(tableName);
      if (columnHeader == null) {
        columnHeader = new VariantColumnHeader(tableName, regionStatistics);
        tableHeaderMap.put(tableName, columnHeader);
      }
      byte[] types = new byte[variantColumnNum];
      Arrays.fill(types, TSDataType.UNKNOWN.getType());

      for (int i = 0; i < columnNames.size() && i < typeList.size(); i++) {
        final TSDataType type = typeList.get(i);
        if (type == null) {
          continue;
        }
        final String columnName = columnNames.get(i);
        final int typeIndex = columnHeader.getOrAllocateIndex(columnName);
        types = ensureCapacity(types, typeIndex, columnHeader.highWater());
        types[typeIndex] = type.getType();
      }

      return bindTypeArray(tableName, types);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  @Override
  public Map<String, TSDataType> addDeviceVarColumn(
      String tableName, int varColumnPointer, List<String> columnNames, List<TSDataType> typeList) {
    readWriteLock.writeLock().lock();
    try {
      final VariantColumnHeader columnHeader = tableHeaderMap.get(tableName);
      if (columnHeader == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeSchemaMessages.VARIANT_COLUMN_HEADER_NOT_FOUND_0BDD7A49, tableName));
      }
      byte[] types = variantColumnType.get(varColumnPointer);
      if (types == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeSchemaMessages.VARIANT_COLUMN_POINTER_RELEASED_B3A88786, varColumnPointer));
      }
      final long oldTypesMemory = RamUsageEstimator.sizeOf(types);
      boolean conflict = false;

      for (int i = 0; i < columnNames.size(); i++) {
        final String columnName = columnNames.get(i);
        final TSDataType type = typeList.get(i);
        if (type == null) {
          continue;
        }
        final int typeIndex = columnHeader.getOrAllocateIndex(columnName);
        types = ensureCapacity(types, typeIndex, columnHeader.highWater());
        final byte existing = types[typeIndex];
        if (existing == TSDataType.UNKNOWN.getType()) {
          // only unknown can be bound
          types[typeIndex] = type.getType();
        } else if (existing != type.getType()) {
          // another writer has bound a different type, keep it and report the device to the caller
          conflict = true;
        }
      }
      variantColumnType.set(varColumnPointer, types);
      final long typesMemoryDelta = RamUsageEstimator.sizeOf(types) - oldTypesMemory;
      if (typesMemoryDelta > 0) {
        requestMemory(tableName, typesMemoryDelta);
      }
      return conflict ? buildDeviceVarColumns(columnHeader, types) : null;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  @Override
  public Map<String, TSDataType> getDeviceVarColumns(
      final String tableName, final int varColumnPointer) {
    readWriteLock.readLock().lock();
    try {
      final VariantColumnHeader columnHeader = tableHeaderMap.get(tableName);
      if (columnHeader == null) {
        return Collections.emptyMap();
      }
      final byte[] types =
          varColumnPointer >= 0 && varColumnPointer < variantColumnType.size()
              ? variantColumnType.get(varColumnPointer)
              : null;
      // invalid or recycled pointer maps every column to UNKNOWN
      return buildDeviceVarColumns(columnHeader, types);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  private Map<String, TSDataType> buildDeviceVarColumns(
      final VariantColumnHeader columnHeader, final byte[] types) {
    final Map<String, Integer> columnIndexMap = columnHeader.getColumnIndexMap();
    final Map<String, TSDataType> result = new HashMap<>(columnIndexMap.size());
    for (final Map.Entry<String, Integer> entry : columnIndexMap.entrySet()) {
      final int columnIndex = entry.getValue();
      result.put(
          entry.getKey(),
          types != null && columnIndex < types.length
              ? TSDataType.getTsDataType(types[columnIndex])
              : TSDataType.UNKNOWN);
    }
    return result;
  }

  @Override
  public int dropDeviceVarColumn(String tableName, String columnName, Set<Integer> devicePointers) {
    readWriteLock.writeLock().lock();
    try {
      final VariantColumnHeader columnHeader = tableHeaderMap.get(tableName);
      if (columnHeader == null) {
        return VariantColumnHeader.NULL_VALUE;
      }
      final int slot = columnHeader.indexOf(columnName);
      if (slot == VariantColumnHeader.NULL_VALUE) {
        return VariantColumnHeader.NULL_VALUE;
      }
      for (final int pointer : devicePointers) {
        if (pointer < 0 || pointer >= variantColumnType.size()) {
          continue;
        }
        final byte[] types = variantColumnType.get(pointer);
        if (types == null || slot >= types.length) {
          continue;
        }
        types[slot] = TSDataType.UNKNOWN.getType();
      }
      return columnHeader.removeColumn(columnName);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  @Override
  public int removeDeviceVarColumn(final String tableName, final int pointer) {
    readWriteLock.writeLock().lock();
    try {
      if (pointer < 0 || pointer >= variantColumnType.size()) {
        return NULL_POINTER;
      }
      final byte[] types = variantColumnType.get(pointer);
      if (types == null) {
        return NULL_POINTER;
      }
      variantColumnType.set(pointer, null);
      freeVariantColumnPointers.set(pointer);
      nextVariantColumnPointer = Math.min(nextVariantColumnPointer, pointer);
      releaseMemory(tableName, RamUsageEstimator.sizeOf(types));
      return pointer;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  private int bindTypeArray(final String tableName, final byte[] types) {
    int pointer = freeVariantColumnPointers.nextSetBit(nextVariantColumnPointer);
    if (pointer < 0) {
      pointer = variantColumnType.size();
      variantColumnType.add(types);
      requestMemory(tableName, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
    } else {
      variantColumnType.set(pointer, types);
      freeVariantColumnPointers.clear(pointer);
      nextVariantColumnPointer = pointer + 1;
    }
    requestMemory(tableName, RamUsageEstimator.sizeOf(types));
    return pointer;
  }

  private byte[] ensureCapacity(byte[] types, int index, int highWater) {
    if (types.length > index) {
      return types;
    }
    final byte[] grown = Arrays.copyOf(types, highWater);
    Arrays.fill(grown, types.length, grown.length, TSDataType.UNKNOWN.getType());
    return grown;
  }

  private void requestMemory(final String tableName, final long size) {
    if (size <= 0 || regionStatistics == null) {
      return;
    }
    regionStatistics.requestMemory(size);
    regionStatistics.addTableVariantMemory(tableName, size);
  }

  private void releaseMemory(final String tableName, final long size) {
    if (size <= 0 || regionStatistics == null) {
      return;
    }
    regionStatistics.releaseMemory(size);
    regionStatistics.decreaseTableVariantMemory(tableName, size);
  }

  @Override
  public void clear() {
    readWriteLock.writeLock().lock();
    try {
      if (regionStatistics != null) {
        long totalMemory = 0;
        for (final String tableName : tableHeaderMap.keySet()) {
          final long tableMemory = regionStatistics.getTableVariantMemory(tableName);
          if (tableMemory > 0) {
            regionStatistics.decreaseTableVariantMemory(tableName, tableMemory);
            totalMemory += tableMemory;
          }
        }
        if (totalMemory > 0) {
          regionStatistics.releaseMemory(totalMemory);
        }
      }
      tableHeaderMap = new HashMap<>();
      variantColumnType = new ArrayList<>();
      freeVariantColumnPointers = new BitSet(0);
      nextVariantColumnPointer = 0;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  @Override
  public boolean createSnapshot(File targetDir) {
    readWriteLock.readLock().lock();
    try {
      // TODO: write SNAPSHOT_VERSION and the store data to
      //  SchemaConstant.VARIANT_COLUMN_SNAPSHOT_TMP, then rename it to
      //  SchemaConstant.VARIANT_COLUMN_SNAPSHOT
      return false;
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  @Override
  public void loadFromSnapshot(File snapshotDir) throws IOException {
    readWriteLock.writeLock().lock();
    try {
      // TODO: load SchemaConstant.VARIANT_COLUMN_SNAPSHOT from snapshotDir, read SNAPSHOT_VERSION
      //  from the head and branch the deserialization by it
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }
}
