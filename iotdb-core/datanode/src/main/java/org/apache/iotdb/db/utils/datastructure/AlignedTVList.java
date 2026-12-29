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

package org.apache.iotdb.db.utils.datastructure;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.queryengine.execution.MemoryEstimationHelper;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.AlignedPointReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALWriteUtils;
import org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.TsBlockUtil;
import org.apache.tsfile.read.common.block.column.TimeColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;

import java.io.DataInputStream;
import java.io.IOException;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.ARRAY_SIZE;
import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.TVLIST_SORT_ALGORITHM;
import static org.apache.iotdb.db.utils.MemUtils.getBinarySize;
import static org.apache.iotdb.db.utils.ModificationUtils.isPointDeleted;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_OBJECT_REF;

public abstract class AlignedTVList extends TVList {
  private static final int LARGE_APPEND_BLOCK_THRESHOLD = 8;

  // A fresh block has timestamps and the two array headers and references charged by
  // alignedTvListArrayMemCost. Value arrays are charged when their first value is written.
  public static final long NEW_BLOCK_BASE_BYTES =
      (long) ARRAY_SIZE * Long.BYTES + 2L * (NUM_BYTES_ARRAY_HEADER + NUM_BYTES_OBJECT_REF);

  private static final long BITMAP_RAM_COST =
      BitMap.createBitMapDynamically(ARRAY_SIZE).ramBytesUsed();

  // Data types of this aligned tvList
  protected List<TSDataType> dataTypes;

  /** Slots reserved on the first materialization; 0 disables it. */
  private int preallocatedBlockNum;

  // Type per column; kept in sync by the constructor and extendColumns.
  private Type[] columnTypes;

  // Record total memory size of binary column
  protected long[] memoryBinaryChunkSize;

  // Number and memory cost of primitive arrays that have been allocated for each value column
  private int[] materializedValueArrayCounts;
  private long materializedValueArrayMemCost;
  private long materializedBitmapMemoryCost;
  private long arrayMemCostWithoutPrimitiveArraysAndIndex;
  // Last array/structure RAM sizes reconciled into the owning MemTable's WriteMemoryBlocks.
  // Query-side sort() may allocate indices/segmentMovedMap without charging the write blocks, so
  // TsFileProcessor must diff post-write actual RAM against what was previously accounted rather
  // than against a live pre-write snapshot.
  private boolean ramSizeAccounted;
  private long accountedArrayRamSize;
  private long accountedStructureRamSize;

  // Cached calculateContainerRamCost(null); invalidated on structural changes.
  private long structureRamCost;
  private boolean structureRamCostDirty = true;

  // Last row written per column in the open block; rows before it are implicit nulls.
  private int[] blockLastRow;
  // Columns with a value array in the open block; one bit per column.
  private BitMap touchedColumns;
  private int touchedColumnCount;
  // Whether this list may contain a null value at all. When false, readers skip all null handling.
  private boolean hasNull;
  // Capacity hint for the current bulk append; 0 outside large appends.
  private int appendBlockCapacityHint;

  /** A prepared partial clone; commit() only moves captured references. */
  public static final class PartialClonePlan {
    private final AlignedTVList sourceList;
    private final AlignedTVList cloneList;
    // The columns retained by the source. commit() derives the moved columns from this set, so
    // no O(N) move-plan arrays need to be allocated during preparation.
    private final Set<Integer> retainedColumns;
    private final long sourceBitmapMemoryCost;
    private final long cloneBitmapMemoryCost;

    private boolean committed;

    private PartialClonePlan(
        AlignedTVList sourceList,
        AlignedTVList cloneList,
        Set<Integer> retainedColumns,
        long sourceBitmapMemoryCost,
        long cloneBitmapMemoryCost) {
      this.sourceList = sourceList;
      this.cloneList = cloneList;
      this.retainedColumns = retainedColumns;
      this.sourceBitmapMemoryCost = sourceBitmapMemoryCost;
      this.cloneBitmapMemoryCost = cloneBitmapMemoryCost;
    }

    public AlignedTVList getCloneList() {
      return cloneList;
    }

    /** Commit the prepared ownership transfer. This method is idempotent and allocation-free. */
    public synchronized void commit() {
      if (committed) {
        return;
      }
      sourceList.commitPartialClone(this);
      committed = true;
    }
  }

  // Data type list -> list of TVList, add 1 when expanded -> primitive array of basic type.
  // A null primitive array means all existing rows in that block are null for the column.
  // Index relation: columnIndex(dataTypeIndex) -> arrayIndex -> elementIndex
  protected List<List<Object>> values;

  // Data type list -> list of BitMap, add 1 when expanded -> BitMap(maybe null), marked means the
  // Value is null
  // Index relation: columnIndex(dataTypeIndex) -> arrayIndex -> elementIndex
  protected List<List<BitMap>> bitMaps;

  // not null when constructed by queries for tree model
  BitMap allValueColDeletedMap;
  // constructed after deletion
  BitMap timeColDeletedMap;

  // A marked bit means sorting changed at least one value index in the corresponding segment.
  private BitMap segmentMovedMap;

  protected int timeDeletedCnt = 0;

  private final AlignedTVList outer = this;

  AlignedTVList(List<TSDataType> types) {
    this(types, true, 0);
  }

  AlignedTVList(List<TSDataType> types, boolean initializeValueColumns) {
    this(types, initializeValueColumns, 0);
  }

  AlignedTVList(List<TSDataType> types, boolean initializeValueColumns, int preallocatedBlockNum) {
    super();
    this.preallocatedBlockNum = Math.max(0, preallocatedBlockNum);
    dataTypes = types;
    columnTypes = resolveColumnTypes(types);
    memoryBinaryChunkSize = new long[dataTypes.size()];
    materializedValueArrayCounts = new int[dataTypes.size()];
    blockLastRow = new int[dataTypes.size()];
    touchedColumns = new BitMap(dataTypes.size());

    values = new ArrayList<>(types.size());
    for (int i = 0; i < types.size(); i++) {
      // The container allocates no slot array until the column's first non-null block.
      values.add(initializeValueColumns ? new LazyBlockList<>(0, preallocatedBlockNum) : null);
    }
    // arrayMemCostWithoutPrimitiveArrays depends on per-column value arrays, so values must be
    // initialized before computing it
    refreshArrayMemCostWithoutPrimitiveArrays();
  }

  /** Resolve the Type interface of every column, leaving a null slot for a non-existent column. */
  private static Type[] resolveColumnTypes(List<TSDataType> types) {
    Type[] resolved = new Type[types.size()];
    for (int i = 0; i < resolved.length; i++) {
      TSDataType dataType = types.get(i);
      resolved[i] = dataType == null ? null : Type.fromTsDataType(dataType);
    }
    return resolved;
  }

  public static AlignedTVList newAlignedList(List<TSDataType> dataTypes) {
    return newAlignedList(dataTypes, true, 0);
  }

  public static AlignedTVList newAlignedList(
      List<TSDataType> dataTypes, boolean initializeValueColumns) {
    return newAlignedList(dataTypes, initializeValueColumns, 0);
  }

  public static AlignedTVList newAlignedList(
      List<TSDataType> dataTypes, boolean initializeValueColumns, int preallocatedBlockNum) {
    switch (TVLIST_SORT_ALGORITHM) {
      case QUICK:
        return new QuickAlignedTVList(dataTypes, initializeValueColumns, preallocatedBlockNum);
      case BACKWARD:
        return new BackAlignedTVList(dataTypes, initializeValueColumns, preallocatedBlockNum);
      default:
        return new TimAlignedTVList(dataTypes, initializeValueColumns, preallocatedBlockNum);
    }
  }

  private List<Object> convertToType(TSDataType to, TSDataType from, List<Object> originalValues) {
    if (!to.isCompatible(from)) {
      return null;
    }
    return originalValues.stream()
        .map(o -> o == null ? null : to.castFromArray(from, o))
        .collect(Collectors.toList());
  }

  @Override
  @TestOnly
  public TVList getTvListByColumnIndex(
      List<Integer> columnIndexList, List<TSDataType> dataTypeList, boolean ignoreAllNullRows) {
    List<List<Object>> values = new ArrayList<>();
    List<List<BitMap>> bitMaps = null;
    for (int i = 0; i < columnIndexList.size(); i++) {
      // columnIndex == -1 means querying a non-exist column, add null column here
      Integer columnIndex = columnIndexList.get(i);
      if (columnIndex == -1) {
        values.add(null);
      } else {
        List<Object> column = this.values.get(columnIndex);
        if (dataTypeList.get(i) == this.dataTypes.get(columnIndex)) {
          values.add(column);
        } else {
          values.add(convertToType(dataTypeList.get(i), this.dataTypes.get(columnIndex), column));
        }

        if (this.bitMaps != null && this.bitMaps.get(columnIndex) != null) {
          if (bitMaps == null) {
            bitMaps = new ArrayList<>(columnIndexList.size());
            for (int j = 0; j < columnIndexList.size(); j++) {
              bitMaps.add(null);
            }
          }
          bitMaps.set(i, this.bitMaps.get(columnIndex));
        }
      }
    }
    AlignedTVList alignedTvList = AlignedTVList.newAlignedList(new ArrayList<>(dataTypeList));
    alignedTvList.timestamps = this.timestamps;
    alignedTvList.indices = this.indices;
    alignedTvList.segmentMovedMap = cloneSegmentMovedMap();
    alignedTvList.values = values;
    alignedTvList.bitMaps = bitMaps;
    alignedTvList.rowCount = this.rowCount;
    // for table model, we won't discard any row even if all value columns are null
    alignedTvList.allValueColDeletedMap = ignoreAllNullRows ? getAllValueColDeletedMap() : null;
    alignedTvList.timeColDeletedMap = this.timeColDeletedMap;
    alignedTvList.timeDeletedCnt = this.timeDeletedCnt;
    alignedTvList.materializedBitmapMemoryCost = calculateBitmapRamCost(bitMaps, null);
    // Keep the open-block progress so the projection reports the same nulls.
    alignedTvList.hasNull = hasNull;
    alignedTvList.blockLastRow = new int[columnIndexList.size()];
    alignedTvList.touchedColumns = new BitMap(columnIndexList.size());
    for (int i = 0; i < columnIndexList.size(); i++) {
      int sourceColumnIndex = columnIndexList.get(i);
      if (sourceColumnIndex != -1 && isTouched(sourceColumnIndex)) {
        alignedTvList.blockLastRow[i] = blockLastRow[sourceColumnIndex];
        alignedTvList.markTouched(i);
      }
    }
    for (int i = 0; i < columnIndexList.size(); i++) {
      int columnIndex = columnIndexList.get(i);
      if (columnIndex != -1 && values.get(i) != null) {
        int materializedArrayCount = materializedValueArrayCounts[columnIndex];
        alignedTvList.materializedValueArrayCounts[i] = materializedArrayCount;
        alignedTvList.materializedValueArrayMemCost +=
            (long) materializedArrayCount * primitiveArrayMemCost(dataTypeList.get(i));
      }
    }
    return alignedTvList;
  }

  @Override
  public synchronized AlignedTVList cloneForFlushSort() {
    AlignedTVList cloneList = AlignedTVList.newAlignedList(new ArrayList<>(dataTypes));
    cloneAs(cloneList);
    cloneList.timeDeletedCnt = this.timeDeletedCnt;
    cloneList.memoryBinaryChunkSize = this.memoryBinaryChunkSize;
    cloneList.values = this.values;
    cloneList.bitMaps = this.bitMaps;
    cloneList.timeColDeletedMap = this.timeColDeletedMap;
    cloneList.segmentMovedMap = cloneSegmentMovedMap();
    cloneList.materializedValueArrayCounts =
        Arrays.copyOf(materializedValueArrayCounts, materializedValueArrayCounts.length);
    cloneList.materializedValueArrayMemCost = materializedValueArrayMemCost;
    cloneList.materializedBitmapMemoryCost = materializedBitmapMemoryCost;
    cloneList.hasNull = hasNull;
    cloneList.blockLastRow = Arrays.copyOf(blockLastRow, blockLastRow.length);
    cloneList.touchedColumns = touchedColumns.clone();
    cloneList.touchedColumnCount = touchedColumnCount;
    return cloneList;
  }

  @Override
  public synchronized AlignedTVList clone() {
    AlignedTVList cloneList = AlignedTVList.newAlignedList(new ArrayList<>(dataTypes));
    cloneAs(cloneList);
    cloneColumnDataTo(cloneList, null);
    cloneList.segmentMovedMap = cloneSegmentMovedMap();
    cloneList.materializedValueArrayCounts =
        Arrays.copyOf(materializedValueArrayCounts, materializedValueArrayCounts.length);
    cloneList.materializedValueArrayMemCost = materializedValueArrayMemCost;
    if (this.ramSizeAccounted) {
      cloneList.setAccountedRamSize(this.accountedArrayRamSize, this.accountedStructureRamSize);
    }
    cloneList.hasNull = hasNull;
    cloneList.blockLastRow = Arrays.copyOf(blockLastRow, blockLastRow.length);
    cloneList.touchedColumns = touchedColumns.clone();
    cloneList.touchedColumnCount = touchedColumnCount;
    return cloneList;
  }

  /**
   * Prepare a partial clone without changing this TVList. The returned plan must be committed only
   * after the query-memory reservation succeeds.
   */
  public synchronized PartialClonePlan preparePartialClone(Set<Integer> columnsToClone) {
    Set<Integer> retainedColumns =
        new HashSet<>(
            Objects.requireNonNull(
                columnsToClone,
                DataNodeMiscMessages.EXCEPTION_COLUMNSTOCLONE_CANNOT_BE_NULL_458FDF37));
    AlignedTVList cloneList = AlignedTVList.newAlignedList(new ArrayList<>(dataTypes), false);
    // Pre-create the inner value lists for the retained columns; the other slots stay null until
    // the ownership transfer moves the source columns into place.
    for (int i = 0; i < values.size(); i++) {
      if (retainedColumns.contains(i)) {
        cloneList.values.set(i, new ArrayList<>(values.get(i).size()));
      }
    }
    cloneAs(cloneList);
    cloneColumnDataTo(cloneList, retainedColumns);
    cloneList.segmentMovedMap = cloneSegmentMovedMap();
    return prepareMovePlan(cloneList, retainedColumns);
  }

  private PartialClonePlan prepareMovePlan(AlignedTVList cloneList, Set<Integer> retainedColumns) {
    Objects.requireNonNull(
        cloneList, DataNodeMiscMessages.EXCEPTION_CLONELIST_CANNOT_BE_NULL_47AEEA8F);
    int columnCount = values.size();
    if (cloneList.values.size() != columnCount
        || cloneList.memoryBinaryChunkSize.length != memoryBinaryChunkSize.length) {
      throw new IllegalStateException(
          DataNodeMiscMessages
              .EXCEPTION_TARGET_ALIGNEDTVLIST_HAS_INCOMPATIBLE_COLUMN_CONTAINERS_31FAC613);
    }

    // Validate the move without allocating any O(N) move-plan arrays; commit() re-derives the
    // moved columns from the retained set, which only needs this validation to be complete.
    for (int i = 0; i < columnCount; i++) {
      if (retainedColumns.contains(i)) {
        continue;
      }

      if (values.get(i) == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_MOVE_08D46037,
                i));
      }
      if (cloneList.values.get(i) != null) {
        throw new IllegalStateException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_TARGET_VALUE_COLUMN_INDEX_ARG_IS_NOT_READY_FOR_MOVE_7889C74F,
                i));
      }

      if (bitMaps != null && bitMaps.get(i) != null) {
        if (cloneList.bitMaps == null
            || cloneList.bitMaps.size() != bitMaps.size()
            || cloneList.bitMaps.get(i) != null) {
          throw new IllegalStateException(
              String.format(
                  DataNodeMiscMessages
                      .EXCEPTION_TARGET_BITMAP_COLUMN_INDEX_ARG_IS_NOT_READY_FOR_MOVE_AE3B5F88,
                  i));
        }
      }
    }

    return new PartialClonePlan(
        this,
        cloneList,
        retainedColumns,
        calculateBitmapRamCost(bitMaps, retainedColumns),
        calculateBitmapRamCost(bitMaps, null));
  }

  private synchronized void commitPartialClone(PartialClonePlan plan) {
    // The clone keeps the deep-copied retained columns, so copy their accounting too.
    for (int i = 0; i < dataTypes.size(); i++) {
      int materializedCount = materializedValueArrayCounts[i];
      plan.cloneList.materializedValueArrayCounts[i] = materializedCount;
      if (materializedCount > 0) {
        plan.cloneList.materializedValueArrayMemCost +=
            (long) materializedCount * primitiveArrayMemCost(dataTypes.get(i));
      }
    }
    Set<Integer> retainedColumns = plan.retainedColumns;
    for (int i = 0; i < dataTypes.size(); i++) {
      if (retainedColumns.contains(i)) {
        continue;
      }

      // Move value arrays and bitmaps from the source to the clone. The clone was created with
      // empty column containers, so the moved references are set into place.
      List<Object> columnValues = values.get(i);
      if (columnValues == null) {
        // Defensive: prepareMovePlan already validated that every moved column is materialized.
        continue;
      }
      plan.cloneList.values.set(i, columnValues);
      values.set(i, null);
      List<BitMap> columnBitMaps = bitMaps == null ? null : bitMaps.get(i);
      if (columnBitMaps != null) {
        plan.cloneList.bitMaps.set(i, columnBitMaps);
        bitMaps.set(i, null);
      }
      memoryBinaryChunkSize[i] = 0;

      // The source no longer owns the moved column's materialized arrays.
      int materializedCount = materializedValueArrayCounts[i];
      materializedValueArrayCounts[i] = 0;
      if (materializedCount > 0) {
        materializedValueArrayMemCost -=
            (long) materializedCount * primitiveArrayMemCost(dataTypes.get(i));
      }
    }

    materializedBitmapMemoryCost = plan.sourceBitmapMemoryCost;
    plan.cloneList.materializedBitmapMemoryCost = plan.cloneBitmapMemoryCost;
    // Both lists share the open-block progress until a column moves.
    plan.cloneList.hasNull = hasNull;
    plan.cloneList.blockLastRow = Arrays.copyOf(blockLastRow, blockLastRow.length);
    plan.cloneList.touchedColumns = touchedColumns.clone();
    plan.cloneList.touchedColumnCount = touchedColumnCount;
    for (int i = 0; i < dataTypes.size(); i++) {
      if (!plan.retainedColumns.contains(i)) {
        clearTouched(i);
        blockLastRow[i] = 0;
      }
    }
    // Refresh the cached per-block cost after the retained columns changed on both lists.
    refreshArrayMemCostWithoutPrimitiveArrays();
    plan.cloneList.refreshArrayMemCostWithoutPrimitiveArrays();
    if (this.ramSizeAccounted) {
      plan.cloneList.setAccountedRamSize(
          this.accountedArrayRamSize, this.accountedStructureRamSize);
    }
    invalidateStructureRamCost();
    plan.cloneList.invalidateStructureRamCost();
  }

  /**
   * Release memory for non-query columns in this TVList. This is used during memory ownership
   * transfer from write process to read process to reduce memory footprint. Only columns that are
   * accessed by active queries are retained; all other columns are released.
   *
   * @param columnsToKeep set of column indices that are accessed by queries and should be kept. A
   *     null set means no access information is available and nothing is released. An empty set
   *     means all queries are tracked but only access the time column, so all value columns are
   *     released.
   */
  public synchronized void releaseNonQueryColumns(Set<Integer> columnsToKeep) {
    if (columnsToKeep == null) {
      return;
    }

    for (int i = 0; i < values.size(); i++) {
      // Skip columns that should be kept or are already null
      if (columnsToKeep.contains(i)) {
        continue;
      }

      List<Object> columnValues = values.get(i);
      if (columnValues == null) {
        continue;
      }

      // Release memory for non-query columns
      for (Object dataArray : columnValues) {
        if (dataArray != null) {
          PrimitiveArrayManager.release(dataArray);
        }
      }
      values.set(i, null);
      memoryBinaryChunkSize[i] = 0;
      clearTouched(i);
      blockLastRow[i] = 0;

      // Release bitmap memory for non-query columns
      if (bitMaps != null && bitMaps.get(i) != null) {
        bitMaps.set(i, null);
      }

      // Remove the released column from the materialized-array accounting
      int materializedCount = materializedValueArrayCounts[i];
      materializedValueArrayCounts[i] = 0;
      if (materializedCount > 0) {
        materializedValueArrayMemCost -=
            (long) materializedCount * primitiveArrayMemCost(dataTypes.get(i));
      }
    }

    materializedBitmapMemoryCost = calculateBitmapRamCost(bitMaps, columnsToKeep);
    // Refresh the cached per-block cost after releasing columns
    refreshArrayMemCostWithoutPrimitiveArrays();
    invalidateStructureRamCost();
  }

  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  @Override
  public synchronized void putAlignedValue(long timestamp, Object[] value) {
    checkExpansion();
    int arrayIndex = rowCount / ARRAY_SIZE;
    int elementIndex = rowCount % ARRAY_SIZE;
    maxTime = Math.max(maxTime, timestamp);
    minTime = Math.min(minTime, timestamp);
    timestamps.get(arrayIndex)[elementIndex] = timestamp;
    for (int i = 0; i < values.size(); i++) {
      Object columnValue = value[i];
      if (columnValue == null) {
        markNullValue(i, arrayIndex, elementIndex);
        continue;
      }
      writeCell(i, arrayIndex, elementIndex, columnValue);
    }
    if (indices != null) {
      indices.get(arrayIndex)[elementIndex] = rowCount;
    }
    rowCount++;
    if (sorted) {
      if (rowCount > 1 && timestamp < getTime(rowCount - 2)) {
        sorted = false;
        segmentMovedMap = null;
        invalidateStructureRamCost();
      } else {
        seqRowCount++;
      }
    }
  }

  /** Writes one row whose arrays only contain the written columns. */
  public synchronized void putAlignedValue(long timestamp, Object[] value, int[] destColumns) {
    checkExpansion();
    int arrayIndex = rowCount / ARRAY_SIZE;
    int elementIndex = rowCount % ARRAY_SIZE;
    maxTime = Math.max(maxTime, timestamp);
    minTime = Math.min(minTime, timestamp);
    timestamps.get(arrayIndex)[elementIndex] = timestamp;
    for (int i = 0; i < destColumns.length; i++) {
      int columnIndex = destColumns[i];
      Object columnValue = value[i];
      if (columnValue == null) {
        markNullValue(columnIndex, arrayIndex, elementIndex);
        continue;
      }
      writeCell(columnIndex, arrayIndex, elementIndex, columnValue);
    }
    if (destColumns.length < dataTypes.size()) {
      // Unwritten columns make the row null without a bitmap update.
      hasNull = true;
    }
    if (indices != null) {
      indices.get(arrayIndex)[elementIndex] = rowCount;
    }
    rowCount++;
    if (sorted) {
      if (rowCount > 1 && timestamp < getTime(rowCount - 2)) {
        sorted = false;
        segmentMovedMap = null;
        invalidateStructureRamCost();
      } else {
        seqRowCount++;
      }
    }
  }

  @Override
  public Object getAlignedValue(int index) {
    return getAlignedValueForQuery(index, null, null);
  }

  @Override
  protected TimeValuePair getTimeValuePair(
      int index, long time, Integer floatPrecision, TSEncoding encoding) {
    throw new UnsupportedOperationException(ERR_DATATYPE_NOT_CONSISTENT);
  }

  @Override
  public TimeValuePair getTimeValuePair(int index) {
    return new TimeValuePair(
        getTime(index), (TsPrimitiveType) getAlignedValueForQuery(index, null, null));
  }

  private Object getAlignedValueForQuery(
      int index, Integer floatPrecision, List<TSEncoding> encodingList) {
    if (index >= rowCount) {
      throw new ArrayIndexOutOfBoundsException(index);
    }
    int valueIndex =
        (indices != null) ? indices.get(index / ARRAY_SIZE)[index % ARRAY_SIZE] : index;
    return getAlignedValueByValueIndex(valueIndex, null, floatPrecision, encodingList);
  }

  @SuppressWarnings("java:S6541")
  private TsPrimitiveType getAlignedValueByValueIndex(
      int valueIndex,
      int[] validIndexesForTimeDuplicatedRows,
      Integer floatPrecision,
      List<TSEncoding> encodingList) {
    if (valueIndex >= rowCount) {
      throw new ArrayIndexOutOfBoundsException(valueIndex);
    }
    TsPrimitiveType[] vector = new TsPrimitiveType[values.size()];
    for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
      List<Object> columnValues = values.get(columnIndex);
      int validValueIndex;
      if (validIndexesForTimeDuplicatedRows != null) {
        validValueIndex = validIndexesForTimeDuplicatedRows[columnIndex];
      } else {
        validValueIndex = valueIndex;
      }
      if (columnValues == null || isNullValue(validValueIndex, columnIndex)) {
        continue;
      }
      vector[columnIndex] =
          getPrimitiveTypeByValueIndex(
              validValueIndex,
              columnIndex,
              getPhysicalType(dataTypes.get(columnIndex)),
              dataTypes.get(columnIndex),
              dataTypes.get(columnIndex),
              floatPrecision,
              encodingList == null ? null : encodingList.get(columnIndex));
    }
    return Type.fromTsDataType(TSDataType.VECTOR).getTsPrimitiveType(vector);
  }

  private static Type getPhysicalType(TSDataType dataType) {
    if (dataType == TSDataType.DATE) {
      return Type.fromTsDataType(TSDataType.INT32);
    }
    if (dataType == TSDataType.TIMESTAMP) {
      return Type.fromTsDataType(TSDataType.INT64);
    }
    if (dataType.isBinary()) {
      return Type.fromTsDataType(TSDataType.TEXT);
    }
    return Type.fromTsDataType(dataType);
  }

  private TsPrimitiveType getPrimitiveTypeByValueIndex(
      int valueIndex,
      int columnIndex,
      Type resultType,
      TSDataType sourceDataType,
      TSDataType targetDataType,
      Integer floatPrecision,
      TSEncoding encoding) {
    int arrayIndex = valueIndex / ARRAY_SIZE;
    int elementIndex = valueIndex % ARRAY_SIZE;
    TsPrimitiveType value;
    if (sourceDataType == targetDataType) {
      value =
          resultType.getValueAsTsPrimitiveType(
              values.get(columnIndex).get(arrayIndex), elementIndex);
    } else {
      value =
          resultType.getTsPrimitiveType(
              targetDataType.castFromSingleValue(
                  sourceDataType, getObjectByValueIndex(valueIndex, columnIndex)));
    }
    if (floatPrecision != null && encoding != null) {
      if (value.getDataType() == TSDataType.FLOAT) {
        value.setFloat(roundValueWithGivenPrecision(value.getFloat(), floatPrecision, encoding));
      } else if (value.getDataType() == TSDataType.DOUBLE) {
        value.setDouble(roundValueWithGivenPrecision(value.getDouble(), floatPrecision, encoding));
      }
    }
    return value;
  }

  public void extendColumn(TSDataType dataType) {
    extendColumns(Collections.singletonList(dataType));
  }

  /** Add columns with implicit nulls for existing rows, resizing accounting arrays once. */
  public void extendColumns(List<TSDataType> newDataTypes) {
    if (newDataTypes.isEmpty()) {
      return;
    }
    int existingBlockCount = timestamps.size();
    int firstNewColumn = dataTypes.size();
    for (TSDataType dataType : newDataTypes) {
      // The new column is null for every open block and stays lazy until its first non-null value.
      if (bitMaps != null) {
        bitMaps.add(null);
      }
      values.add(new LazyBlockList<>(existingBlockCount, preallocatedBlockNum));
      dataTypes.add(dataType);
    }
    // Recompute the full-width memory estimate only once for the entire batch.
    refreshArrayMemCostWithoutPrimitiveArrays();
    columnTypes = Arrays.copyOf(columnTypes, dataTypes.size());
    for (int i = firstNewColumn; i < columnTypes.length; i++) {
      columnTypes[i] = Type.fromTsDataType(dataTypes.get(i));
    }
    memoryBinaryChunkSize = Arrays.copyOf(memoryBinaryChunkSize, dataTypes.size());
    materializedValueArrayCounts = Arrays.copyOf(materializedValueArrayCounts, dataTypes.size());
    blockLastRow = Arrays.copyOf(blockLastRow, dataTypes.size());
    if (touchedColumns.getSize() < dataTypes.size()) {
      BitMap grownTouched = new BitMap(dataTypes.size());
      BitMap.copyOfRange(touchedColumns, 0, grownTouched, 0, touchedColumns.getSize());
      touchedColumns = grownTouched;
    }
    invalidateStructureRamCost();
  }

  private Object getObjectByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    return TypeServices.StorageEngine.ARRAY_VALUE_GETTER_SERVICE
        .call(Type.fromTsDataType(dataTypes.get(columnIndex)))
        .get(columnValues.get(arrayIndex), elementIndex);
  }

  /**
   * Get the int value at the given position in AlignedTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public int getIntByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.INT32
        || dataTypes.get(columnIndex) == TSDataType.DATE) {
      return ((int[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (int)
          TSDataType.INT32.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get the long value at the given position in VectorTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public long getLongByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.INT64
        || dataTypes.get(columnIndex) == TSDataType.TIMESTAMP) {
      return ((long[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (long)
          TSDataType.INT64.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get the float value at the given position in VectorTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public float getFloatByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.FLOAT) {
      return ((float[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (float)
          TSDataType.FLOAT.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get the double value at the given position in VectorTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public double getDoubleByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.DOUBLE) {
      return ((double[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (double)
          TSDataType.DOUBLE.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get the Binary value at the given position in VectorTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public Binary getBinaryByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.TEXT
        || dataTypes.get(columnIndex) == TSDataType.BLOB
        || dataTypes.get(columnIndex) == TSDataType.STRING
        || dataTypes.get(columnIndex) == TSDataType.OBJECT) {
      return ((Binary[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (Binary)
          TSDataType.TEXT.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get the boolean value at the given position in VectorTvList.
   *
   * @param rowIndex value index inside this column
   * @param columnIndex index of the column
   * @return the value at this position in VectorTvList
   */
  public boolean getBooleanByValueIndex(int rowIndex, int columnIndex) {
    int arrayIndex = rowIndex / ARRAY_SIZE;
    int elementIndex = rowIndex % ARRAY_SIZE;
    List<Object> columnValues = values.get(columnIndex);
    if (dataTypes.get(columnIndex) == TSDataType.BOOLEAN) {
      return ((boolean[]) columnValues.get(arrayIndex))[elementIndex];
    } else {
      return (Boolean)
          TSDataType.BOOLEAN.castFromSingleValue(
              dataTypes.get(columnIndex), getObjectByValueIndex(rowIndex, columnIndex));
    }
  }

  /**
   * Get whether value is null at the given position in AlignedTvList.
   *
   * @param unsortedRowIndex value index inside this column
   * @param columnIndex index of the column
   * @return boolean
   */
  public boolean isNullValue(int unsortedRowIndex, int columnIndex) {
    if (unsortedRowIndex >= rowCount) {
      return false;
    }
    if (allValueColDeletedMap != null && allValueColDeletedMap.isMarked(unsortedRowIndex)) {
      return true;
    }

    if (columnIndex < 0 || columnIndex >= values.size() || values.get(columnIndex) == null) {
      return true;
    }
    int arrayIndex = unsortedRowIndex / ARRAY_SIZE;
    if (values.get(columnIndex).get(arrayIndex) == null) {
      return true;
    }
    if (!hasNull) {
      return false;
    }
    int elementIndex = unsortedRowIndex % ARRAY_SIZE;
    if (arrayIndex == timestamps.size() - 1 && elementIndex >= blockLastRow[columnIndex]) {
      // The open block's unwritten tail is not materialized until the block closes or is read.
      return true;
    }
    if (bitMaps == null
        || bitMaps.get(columnIndex) == null
        || bitMaps.get(columnIndex).get(arrayIndex) == null) {
      return false;
    }
    List<BitMap> columnBitMaps = bitMaps.get(columnIndex);
    return columnBitMaps.get(arrayIndex).isMarked(elementIndex);
  }

  private boolean isTouched(int columnIndex) {
    return touchedColumns.isMarked(columnIndex);
  }

  private void markTouched(int columnIndex) {
    if (!touchedColumns.isMarked(columnIndex)) {
      touchedColumns.mark(columnIndex);
      touchedColumnCount++;
    }
  }

  private void clearTouched(int columnIndex) {
    if (touchedColumns.isMarked(columnIndex)) {
      touchedColumns.unmark(columnIndex);
      touchedColumnCount--;
    }
  }

  /** Mark the rows [from, toExclusive) of the open block as null for one column. */
  private void markNullRange(int columnIndex, int arrayIndex, int from, int toExclusive) {
    if (from >= toExclusive) {
      return;
    }
    getBitMap(columnIndex, arrayIndex).markRange(from, toExclusive - from);
    hasNull = true;
  }

  /**
   * Returns the open block's populated prefix length for memory admission. An absent value array
   * covers no rows. Once a bitmap exists, it can represent gaps anywhere in this block.
   */
  public int getOpenBlockColumnCoverage(int columnIndex) {
    if (!isTouched(columnIndex)) {
      return 0;
    }
    List<BitMap> columnMaps = bitMaps == null ? null : bitMaps.get(columnIndex);
    return columnMaps != null && columnMaps.get(timestamps.size() - 1) != null
        ? ARRAY_SIZE
        : blockLastRow[columnIndex];
  }

  /** Materializes the open block null tails; not safe on the query thread. */
  private void materializeOpenBlockTails(int upToExclusive) {
    int arrayIndex = timestamps.size() - 1;
    if (arrayIndex < 0) {
      return;
    }
    // Only rows already in the open block may be marked.
    int openBlockRows = Math.min(rowCount - arrayIndex * ARRAY_SIZE, ARRAY_SIZE);
    int limit = Math.min(upToExclusive, openBlockRows);
    for (int columnIndex = 0; columnIndex < dataTypes.size(); columnIndex++) {
      if (!isTouched(columnIndex)
          || values.get(columnIndex) == null
          || values.get(columnIndex).get(arrayIndex) == null) {
        // An absent array already represents a block of nulls.
        continue;
      }
      int lastRow = blockLastRow[columnIndex];
      if (lastRow < limit) {
        markNullRange(columnIndex, arrayIndex, lastRow, limit);
      }
    }
  }

  private void resetOpenBlockState() {
    if (touchedColumnCount > 0) {
      Arrays.fill(blockLastRow, 0);
      touchedColumns.reset();
      touchedColumnCount = 0;
    }
  }

  /** Writes one non-null cell and materializes the null rows it skipped. */
  private void writeCell(int columnIndex, int arrayIndex, int elementIndex, Object columnValue) {
    TSDataType dataType = dataTypes.get(columnIndex);
    Object valueArray = getOrCreateValueArray(columnIndex, arrayIndex, elementIndex);
    columnTypes[columnIndex].addValue(elementIndex, columnValue, valueArray);
    if (dataType.isBinary()) {
      memoryBinaryChunkSize[columnIndex] += getBinarySize((Binary) columnValue);
    }
    int lastRow = blockLastRow[columnIndex];
    if (lastRow != 0 && lastRow < elementIndex) {
      markNullRange(columnIndex, arrayIndex, lastRow, elementIndex);
    }
    blockLastRow[columnIndex] = elementIndex + 1;
    markTouched(columnIndex);
  }

  /** Records the column progress of a batch write. */
  private void recordWrittenSegment(int[] destColumns, int arrayIndex, int elementIdx, int len) {
    int columnCount = getColumnCount(destColumns);
    if (columnCount < dataTypes.size()) {
      // Rows that do not write every column have null cells even if no bitmap was updated.
      hasNull = true;
    }
    for (int j = 0; j < columnCount; j++) {
      int columnIndex = getColumnIndex(destColumns, j);
      if (values.get(columnIndex).get(arrayIndex) == null) {
        continue;
      }
      int lastRow = blockLastRow[columnIndex];
      if (lastRow != 0 && lastRow < elementIdx) {
        markNullRange(columnIndex, arrayIndex, lastRow, elementIdx);
      }
      blockLastRow[columnIndex] = elementIdx + len;
    }
  }

  public List<List<Object>> getValues() {
    return values;
  }

  /** Materializes the open block null tails for raw-container readers. */
  public synchronized void materializeOpenBlockForRead() {
    materializeOpenBlockTails(rowCount);
  }

  public BitMap getSegmentMovedMap() {
    return segmentMovedMap;
  }

  protected void updateSegmentMovedMap() {
    segmentMovedMap = null;
    // Sorting may materialize indices and the moved-segment bitmap.
    invalidateStructureRamCost();
    if (indices == null) {
      return;
    }

    int segmentCount = (rowCount + ARRAY_SIZE - 1) / ARRAY_SIZE;
    for (int segmentIndex = 0; segmentIndex < segmentCount; segmentIndex++) {
      int segmentStart = segmentIndex * ARRAY_SIZE;
      int segmentEnd = Math.min(segmentStart + ARRAY_SIZE, rowCount);
      int[] indexArray = indices.get(segmentIndex);
      for (int rowIndex = segmentStart; rowIndex < segmentEnd; rowIndex++) {
        if (indexArray[rowIndex - segmentStart] != rowIndex) {
          if (segmentMovedMap == null) {
            segmentMovedMap = BitMap.createBitMapDynamically(segmentCount);
          }
          segmentMovedMap.mark(segmentIndex);
          break;
        }
      }
    }
  }

  private BitMap cloneSegmentMovedMap() {
    return segmentMovedMap == null ? null : segmentMovedMap.clone();
  }

  public List<TSDataType> getTsDataTypes() {
    return dataTypes;
  }

  /**
   * Get the union of all columns accessed by queries on this AlignedTVList. This method should be
   * called with queryListLock held for thread safety.
   *
   * @return set of accessed column indices, or null if any query on this TVList is untracked or
   *     does not record accessed columns. An empty (non-null) set means all queries are tracked but
   *     only access the time column (e.g. a time-only scan), so all value columns can be released.
   */
  @Override
  public Set<Integer> getAccessedColumnsForQuery() {
    Set<Integer> accessedColumns = new HashSet<>();
    for (QueryContext queryContext : getQueryContextSet()) {
      Set<Integer> columns = queryContext.getAccessedAlignedColumns(this);
      if (columns == null) {
        return null;
      }
      accessedColumns.addAll(columns);
    }
    return accessedColumns;
  }

  @Override
  /*
   * Must be synchronized with sort() on the same TVList instance: a query may sort
   * this list in place (sort() is synchronized), and a concurrent delete would
   * otherwise read the half-rebuilt indices and throw IndexOutOfBoundsException
   * or delete wrong rows.
   */
  public synchronized int delete(long lowerBound, long upperBound) {
    int deletedNumber = 0;
    for (int columnIndex = 0; columnIndex < dataTypes.size(); columnIndex++) {
      deletedNumber += delete(lowerBound, upperBound, columnIndex).left;
    }
    return deletedNumber;
  }

  @Override
  public synchronized TVList.DeleteResult deleteWithMemSizeDelta(long lowerBound, long upperBound) {
    int deletedNumber = 0;
    long reclaimedMemSize = 0;
    for (int columnIndex = 0; columnIndex < dataTypes.size(); columnIndex++) {
      ColumnDeleteResult columnDeleteResult =
          deleteWithMemSizeDelta(lowerBound, upperBound, columnIndex);
      deletedNumber += columnDeleteResult.deletedPoints();
      reclaimedMemSize += columnDeleteResult.reclaimedMemSize();
    }
    return new TVList.DeleteResult(deletedNumber, reclaimedMemSize);
  }

  /*
   * Must be synchronized with sort() on the same TVList instance: a query may sort
   * this list in place (sort() is synchronized), and a concurrent delete would
   * otherwise read the half-rebuilt indices and throw IndexOutOfBoundsException
   * or delete wrong rows.
   */
  public synchronized int deleteTime(long lowerBound, long upperBound) {
    delete(lowerBound, upperBound);
    int prevDeletedCnt = this.timeDeletedCnt;
    for (int i = 0; i < rowCount; i++) {
      long time = getTime(i);
      if (time >= lowerBound && time <= upperBound) {
        markRowNull(i);
      }
    }
    boolean needUpdateMaxTime = lowerBound <= maxTime && maxTime <= upperBound;
    if (needUpdateMaxTime) {
      updateMaxTime();
    }
    boolean needUpdateMinTime = lowerBound <= minTime && minTime <= upperBound;
    if (needUpdateMinTime) {
      updateMinTime();
    }

    return timeDeletedCnt - prevDeletedCnt;
  }

  public synchronized TVList.DeleteResult deleteTimeWithMemSizeDelta(
      long lowerBound, long upperBound) {
    TVList.DeleteResult valueDeleteResult = deleteWithMemSizeDelta(lowerBound, upperBound);
    long reclaimedMemSize = valueDeleteResult.reclaimedMemSize();
    int prevDeletedCnt = this.timeDeletedCnt;
    for (int i = 0; i < rowCount; i++) {
      long time = getTime(i);
      if (time >= lowerBound && time <= upperBound) {
        markRowNull(i);
      }
    }
    boolean needUpdateMaxTime = lowerBound <= maxTime && maxTime <= upperBound;
    if (needUpdateMaxTime) {
      updateMaxTime();
    }
    boolean needUpdateMinTime = lowerBound <= minTime && minTime <= upperBound;
    if (needUpdateMinTime) {
      updateMinTime();
    }

    return new TVList.DeleteResult(timeDeletedCnt - prevDeletedCnt, reclaimedMemSize);
  }

  public record ColumnDeleteResult(
      int deletedPoints, boolean fullyDeleted, long reclaimedMemSize) {}

  private static final ColumnDeleteResult NO_COLUMN_DELETE_RESULT =
      new ColumnDeleteResult(0, false, 0);

  private void updateMaxTime() {
    long maxTime = Long.MIN_VALUE;
    for (int i = 0; i < rowCount; i++) {
      if (!isTimeDeleted(i)) {
        maxTime = Math.max(maxTime, getTime(i));
      }
    }
    this.maxTime = maxTime;
  }

  private void updateMinTime() {
    long minTime = Long.MAX_VALUE;
    for (int i = 0; i < rowCount; i++) {
      if (!isTimeDeleted(i)) {
        minTime = Math.min(minTime, getTime(i));
      }
    }
    this.minTime = minTime;
  }

  /**
   * Delete points in a specific column.
   *
   * <p>Must be synchronized with {@link #sort()} on the same TVList instance: a query may sort this
   * list in place ({@code sort()} is synchronized), and a concurrent delete would otherwise read
   * the half-rebuilt {@code indices} and throw IndexOutOfBoundsException or delete wrong rows.
   *
   * @param lowerBound deletion lower bound
   * @param upperBound deletion upper bound
   * @param columnIndex column index to be deleted
   * @return Delete info pair. Left: deletedNumber int; right: ifDeleteColumn boolean
   */
  public synchronized Pair<Integer, Boolean> delete(
      long lowerBound, long upperBound, int columnIndex) {
    if (columnIndex >= values.size()) {
      return new Pair<>(0, false);
    }

    int deletedNumber = 0;
    boolean deleteColumn = true;
    for (int i = 0; i < rowCount; i++) {
      long time = getTime(i);
      if (time >= lowerBound && time <= upperBound) {
        int originRowIndex = getValueIndex(i);
        int arrayIndex = originRowIndex / ARRAY_SIZE;
        int elementIndex = originRowIndex % ARRAY_SIZE;
        if (arrayIndex == timestamps.size() - 1 && elementIndex >= blockLastRow[columnIndex]) {
          // The open-block tail is already implicitly null, so the delete is a no-op.
          continue;
        }
        if (markNullValue(columnIndex, arrayIndex, elementIndex)) {
          deletedNumber++;
        }
      } else {
        deleteColumn = false;
      }
    }
    return new Pair<>(deletedNumber, deleteColumn);
  }

  public synchronized ColumnDeleteResult deleteWithMemSizeDelta(
      long lowerBound, long upperBound, int columnIndex) {
    if (columnIndex >= values.size()) {
      return NO_COLUMN_DELETE_RESULT;
    }

    int deletedNumber = 0;
    boolean deleteColumn = true;
    long reclaimedMemSize = 0;
    for (int i = 0; i < rowCount; i++) {
      long time = getTime(i);
      if (time >= lowerBound && time <= upperBound) {
        int originRowIndex = getValueIndex(i);
        int arrayIndex = originRowIndex / ARRAY_SIZE;
        int elementIndex = originRowIndex % ARRAY_SIZE;
        if (arrayIndex == timestamps.size() - 1 && elementIndex >= blockLastRow[columnIndex]) {
          // The open-block tail is implicitly null and has no value bytes to reclaim.
          continue;
        }
        if (markNullValue(columnIndex, arrayIndex, elementIndex)) {
          deletedNumber++;
          TSDataType dataType = dataTypes.get(columnIndex);
          if (dataType.isBinary()) {
            Binary value = getBinaryByValueIndex(originRowIndex, columnIndex);
            if (value != null) {
              reclaimedMemSize += getBinarySize(value);
            }
          } else {
            reclaimedMemSize += dataType.getDataTypeSize();
          }
        }
      } else {
        deleteColumn = false;
      }
    }
    return new ColumnDeleteResult(deletedNumber, deleteColumn, reclaimedMemSize);
  }

  /*
   * Must be synchronized with sort() on the same TVList instance: a query may sort
   * this list in place (sort() is synchronized), and a concurrent delete would
   * otherwise read the half-rebuilt indices and throw IndexOutOfBoundsException
   * or delete wrong rows.
   */
  public synchronized void deleteColumn(int columnIndex) {
    hasNull = true;
    // The removed column is null in every row; drop its open-block progress.
    clearTouched(columnIndex);
    blockLastRow[columnIndex] = 0;
    List<Object> columnValues = values.get(columnIndex);
    if (columnValues == null) {
      invalidateStructureRamCost();
      return;
    }
    for (int arrayIndex = 0; arrayIndex < columnValues.size(); arrayIndex++) {
      if (columnValues.get(arrayIndex) != null) {
        getBitMap(columnIndex, arrayIndex).markAll();
      }
    }
    invalidateStructureRamCost();
  }

  protected Object cloneValue(TSDataType type, Object value) {
    if (value == null) {
      return null;
    }
    return Type.fromTsDataType(type).arrayCopyOf(value, Array.getLength(value));
  }

  /*
   * There are two clone modes:
   * 1. Full clone: columnsToClone is null, meaning no column filter is applied. All columns are
   *    deep-cloned.
   * 2. Partial clone: columnsToClone is non-null. Columns in columnsToClone are deep-cloned for the
   *    query that keeps using the source TVList; columns not in columnsToClone are not copied here.
   *    They are moved from the source TVList to cloneList later, and cloneList becomes the new
   *    working list in the memtable.
   *
   * This method only performs the allocation phase: copy row-level time deletion state, clone
   * requested value/bitmap arrays, and prepare bitmap containers that will be needed by moved
   * columns. It must not clear or move columns from
   * the source TVList here. The destructive move is performed only by PartialClonePlan.commit()
   * after cloneList and the ownership-transfer plan are fully prepared for publication.
   */
  private void cloneColumnDataTo(AlignedTVList cloneList, Set<Integer> columnsToClone) {
    cloneList.timeDeletedCnt = timeDeletedCnt;
    cloneList.timeColDeletedMap = timeColDeletedMap == null ? null : timeColDeletedMap.clone();

    boolean cloneAllColumns = columnsToClone == null;
    System.arraycopy(
        memoryBinaryChunkSize, 0, cloneList.memoryBinaryChunkSize, 0, dataTypes.size());
    boolean hasBitMapsToMove = false;
    for (int i = 0; i < values.size(); i++) {
      // Clone value
      List<Object> columnValues = values.get(i);
      if (columnValues == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_CLONE_795EB1C5,
                i));
      }
      boolean shouldCloneColumn = cloneAllColumns || columnsToClone.contains(i);
      if (!shouldCloneColumn) {
        hasBitMapsToMove |= bitMaps != null && bitMaps.get(i) != null;
        continue;
      }

      if (columnValues instanceof LazyBlockList) {
        // Copy the stored range and its prefix without materializing null slots.
        LazyBlockList<Object> source = (LazyBlockList<Object>) columnValues;
        LazyBlockList<Object> copy = source.copyStructure();
        int first = source.firstStoredBlock();
        int end = Math.min(source.size(), first + source.materializedLength());
        for (int block = first; block < end; block++) {
          copy.set(block, cloneValue(dataTypes.get(i), source.get(block)));
        }
        cloneList.values.set(i, copy);
      } else {
        for (Object valueArray : columnValues) {
          Object clonedValueArray = cloneValue(dataTypes.get(i), valueArray);
          cloneList.values.get(i).add(clonedValueArray);
        }
      }
      // Clone bitmap in columnIndex
      if (bitMaps != null && bitMaps.get(i) != null) {
        List<BitMap> columnBitMaps = bitMaps.get(i);
        if (cloneList.bitMaps == null) {
          cloneList.bitMaps = new ArrayList<>(dataTypes.size());
          for (int j = 0; j < dataTypes.size(); j++) {
            cloneList.bitMaps.add(null);
          }
        }
        if (cloneList.bitMaps.get(i) == null) {
          LazyBlockList<BitMap> cloneColumnBitMaps;
          int first;
          int end;
          if (columnBitMaps instanceof LazyBlockList) {
            LazyBlockList<BitMap> source = (LazyBlockList<BitMap>) columnBitMaps;
            cloneColumnBitMaps = source.copyStructure();
            first = source.firstStoredBlock();
            end = Math.min(source.size(), first + source.materializedLength());
          } else {
            cloneColumnBitMaps = new LazyBlockList<>(columnBitMaps.size(), 0);
            first = 0;
            end = columnBitMaps.size();
          }
          for (int block = first; block < end; block++) {
            BitMap bitMap = columnBitMaps.get(block);
            cloneColumnBitMaps.set(block, bitMap == null ? null : bitMap.clone());
          }
          cloneList.bitMaps.set(i, cloneColumnBitMaps);
        }
      }
    }
    cloneList.materializedBitmapMemoryCost = materializedBitmapMemoryCost;

    if (hasBitMapsToMove && cloneList.bitMaps == null) {
      cloneList.bitMaps = new ArrayList<>(dataTypes.size());
      for (int i = 0; i < dataTypes.size(); i++) {
        cloneList.bitMaps.add(null);
      }
    }
    cloneList.invalidateStructureRamCost();
  }

  @Override
  protected void checkExpansion() {
    if ((rowCount % ARRAY_SIZE) == 0) {
      // Close the previous block before it becomes read-only. The new timestamps block must be
      // registered before blockLastRow is reset: a concurrent scan uses timestamps.size() - 1 as
      // the open block, and pairing the old index with a zeroed blockLastRow would read the whole
      // closed block as null.
      materializeOpenBlockTails(ARRAY_SIZE);
      super.checkExpansion();
      resetOpenBlockState();
    } else {
      super.checkExpansion();
    }
  }

  @Override
  protected void clearValue() {
    for (int i = 0; i < dataTypes.size(); i++) {
      List<Object> columnValues = values.get(i);
      if (columnValues != null) {
        for (Object dataArray : columnValues) {
          if (dataArray != null) {
            PrimitiveArrayManager.release(dataArray);
          }
        }
        columnValues.clear();
      }
      memoryBinaryChunkSize[i] = 0;
    }
    Arrays.fill(materializedValueArrayCounts, 0);
    materializedValueArrayMemCost = 0;
    synchronized (this) {
      ramSizeAccounted = false;
      accountedArrayRamSize = 0;
      accountedStructureRamSize = 0;
    }
    Arrays.fill(blockLastRow, 0);
    touchedColumns.reset();
    touchedColumnCount = 0;
    hasNull = false;
    invalidateStructureRamCost();
  }

  @Override
  protected void clearBitMap() {
    timeColDeletedMap = null;
    allValueColDeletedMap = null;
    timeDeletedCnt = 0;
    for (int i = 0; i < dataTypes.size(); i++) {
      if (bitMaps != null) {
        List<BitMap> columnBitMaps = bitMaps.get(i);
        if (columnBitMaps != null) {
          columnBitMaps.clear();
        }
      }
    }
    materializedBitmapMemoryCost = 0;
    segmentMovedMap = null;
    invalidateStructureRamCost();
  }

  @Override
  protected void expandValues() {
    if (indices != null) {
      indices.add((int[]) getPrimitiveArraysByType(TSDataType.INT32));
    }
    if (segmentMovedMap != null) {
      segmentMovedMap.extend(segmentMovedMap.getSize() + 1);
    }
    for (int i = 0; i < dataTypes.size(); i++) {
      List<Object> columnValues = values.get(i);
      if (columnValues == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_EXPAND_68E0C8B6,
                i));
      }
      columnValues.add(null);
      if (bitMaps != null && bitMaps.get(i) != null) {
        bitMaps.get(i).add(null);
      }
    }
    invalidateStructureRamCost();
  }

  /**
   * @return true if the row is marked, false if it is already marked
   */
  private boolean markRowNull(int i) {
    if (timeColDeletedMap == null) {
      timeColDeletedMap = BitMap.createBitMapDynamically(rowCount);
      // The map is charged by the container cost.
      invalidateStructureRamCost();
    } else if (timeColDeletedMap.getSize() < rowCount) {
      timeColDeletedMap.extend(rowCount);
      invalidateStructureRamCost();
    }
    // use value index so that sorts will not change the nullability
    if (timeColDeletedMap.isMarked(getValueIndex(i))) {
      return false;
    } else {
      timeColDeletedMap.mark(getValueIndex(i));
      timeDeletedCnt++;
      return true;
    }
  }

  /**
   * Get the valid original row index in a column by a given time duplicated original row index
   * list.
   *
   * @param timeDuplicatedOriginRowIndexList The row index list that the time of all indexes are
   *     same.
   * @param columnIndex The index of a given column.
   * @return The original row index of the latest non-null value, or the first row index if all
   *     values in given columns are null.
   */
  public int getValidRowIndexForTimeDuplicatedRows(
      List<Integer> timeDuplicatedOriginRowIndexList, int columnIndex) {
    int validRowIndex = timeDuplicatedOriginRowIndexList.get(0);
    for (int originRowIndex : timeDuplicatedOriginRowIndexList) {
      if (!isNullValue(originRowIndex, columnIndex)) {
        validRowIndex = originRowIndex;
      }
    }
    return validRowIndex;
  }

  protected TimeValuePair getTimeValuePair(
      int index, long time, Integer floatPrecision, List<TSEncoding> encodingList) {
    return new TimeValuePair(
        time, (TsPrimitiveType) getAlignedValueForQuery(index, floatPrecision, encodingList));
  }

  @Override
  public void putAlignedValues(
      long[] time, Object[] value, BitMap[] bitMaps, int start, int end, TSStatus[] results) {
    putAlignedValuesWithMemoryDelta(time, value, bitMaps, null, start, end, results);
  }

  /** Writes rows whose arrays only contain the written columns. */
  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  public void putAlignedValues(
      long[] time,
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results) {
    putAlignedValuesWithMemoryDelta(time, value, bitMaps, destColumns, start, end, results);
  }

  /**
   * Replaces a matching Tablet suffix in place when it is safe, returning the old Binary memory
   * released by the replacement. Mismatched timestamps and lists visible to queries use append.
   */
  public long putAlignedValuesWithMemoryDelta(
      long[] time,
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results) {
    return putAlignedValuesWithMemoryDelta(
        time, value, bitMaps, destColumns, start, end, results, null, null);
  }

  /**
   * Calculates caller-specific memory deltas after selecting the actual path and before mutation.
   * For overwrites, this callback runs while locks keep replaced values stable.
   *
   * @param beforeWrite called once before mutation with {@code true} for an in-place overwrite or
   *     {@code false} for an append; may be null when the caller needs no pre-write calculation
   */
  public long putAlignedValuesWithMemoryDelta(
      long[] time,
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results,
      Consumer<Boolean> beforeWrite) {
    return putAlignedValuesWithMemoryDelta(
        time, value, bitMaps, destColumns, start, end, results, beforeWrite, null);
  }

  /**
   * Appends or overwrites a tablet range. {@code appendedBinaryBytes}, when non-null, holds the
   * retained Binary payload bytes of each input column position, as returned by {@link
   * #computeAppendedBinaryBytes}; sharing one pass with the caller's memory accounting avoids
   * scanning the Binary columns again while appending.
   */
  public long putAlignedValuesWithMemoryDelta(
      long[] time,
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results,
      Consumer<Boolean> beforeWrite,
      long[] appendedBinaryBytes) {
    if (start >= end) {
      return 0;
    }

    if (hasMatchingTabletBounds(time, start, end)) {
      lockQueryList();
      try {
        synchronized (this) {
          if (canOverwriteTablet(time, value, destColumns, start, end)) {
            if (beforeWrite != null) {
              beforeWrite.accept(true);
            }
            return overwriteAlignedValues(
                value, bitMaps, destColumns, start, end, results, rowCount - (end - start));
          }
        }
      } finally {
        unlockQueryList();
      }
    }
    if (beforeWrite != null) {
      beforeWrite.accept(false);
    }
    appendAlignedValues(
        time, value, bitMaps, destColumns, start, end, results, appendedBinaryBytes);
    return 0;
  }

  /**
   * Sums the retained Binary payload sizes of the input range for each column position. Failed and
   * bitmap-marked rows are excluded, matching what an append stores.
   */
  public long[] computeAppendedBinaryBytes(
      Object[] value, BitMap[] bitMaps, int[] destColumns, int start, int end, TSStatus[] results) {
    int columnCount = getColumnCount(destColumns);
    long[] sums = null;
    boolean anyFailure = results != null && containsFailedStatus(results, start, end - start);
    for (int position = 0; position < columnCount; position++) {
      if (value[position] == null
          || !dataTypes.get(getColumnIndex(destColumns, position)).isBinary()) {
        continue;
      }
      if (sums == null) {
        sums = new long[columnCount];
      }
      Binary[] inputValues = (Binary[]) value[position];
      BitMap inputBitMap = bitMaps == null ? null : bitMaps[position];
      boolean anyMarked = inputBitMap != null && inputBitMap.isRangeAnyMarked(start, end - start);
      long sum = 0;
      if (!anyMarked && !anyFailure) {
        for (int rowIndex = start; rowIndex < end; rowIndex++) {
          Binary inputValue = inputValues[rowIndex];
          if (inputValue != null) {
            sum += getBinarySize(inputValue);
          }
        }
      } else {
        // Bitmap-marked rows are read from the byte array directly; getByteArray() would also
        // allocate a copy per cell for the long-backed implementation.
        byte[] marked = anyMarked ? inputBitMap.getByteArray() : null;
        for (int rowIndex = start; rowIndex < end; rowIndex++) {
          if ((marked != null && (marked[rowIndex >>> 3] & (1 << (rowIndex & 7))) != 0)
              || (anyFailure
                  && results[rowIndex] != null
                  && results[rowIndex].code != TSStatusCode.SUCCESS_STATUS.getStatusCode())) {
            continue;
          }
          Binary inputValue = inputValues[rowIndex];
          if (inputValue != null) {
            sum += getBinarySize(inputValue);
          }
        }
      }
      sums[position] = sum;
    }
    return sums;
  }

  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  private synchronized void appendAlignedValues(
      long[] time,
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results,
      long[] appendedBinaryBytes) {
    if (start >= end) {
      // An empty batch (e.g. a recovered memtable) must not append a row-less block: the next
      // write would land in the previous block and the open-block tail would never be nulled.
      return;
    }
    int appendedRows = end - start;
    int targetBlocks = 0;
    if (appendedRows >= LARGE_APPEND_BLOCK_THRESHOLD * ARRAY_SIZE) {
      targetBlocks = (rowCount + appendedRows + ARRAY_SIZE - 1) / ARRAY_SIZE;
    }
    appendBlockCapacityHint = targetBlocks;
    if (targetBlocks > 0) {
      for (List<Object> columnValues : values) {
        if (columnValues instanceof LazyBlockList) {
          ((LazyBlockList<?>) columnValues).reserveCapacity(targetBlocks);
        }
      }
      if (this.bitMaps != null) {
        for (List<BitMap> columnBitMaps : this.bitMaps) {
          if (columnBitMaps instanceof LazyBlockList) {
            ((LazyBlockList<?>) columnBitMaps).reserveCapacity(targetBlocks);
          }
        }
      }
    }
    if (appendedBinaryBytes == null) {
      appendedBinaryBytes =
          computeAppendedBinaryBytes(value, bitMaps, destColumns, start, end, results);
    }
    checkExpansion();
    int idx = start;

    updateMinMaxTimeAndSorted(time, start, end);
    if (!sorted) {
      segmentMovedMap = null;
      invalidateStructureRamCost();
    }

    while (idx < end) {
      int inputRemaining = end - idx;
      int arrayIdx = rowCount / ARRAY_SIZE;
      int elementIdx = rowCount % ARRAY_SIZE;
      int internalRemaining = ARRAY_SIZE - elementIdx;
      if (internalRemaining >= inputRemaining) {
        // the remaining inputs can fit the last array, copy all remaining inputs into last array
        boolean resultsContainFailure =
            results != null && containsFailedStatus(results, idx, inputRemaining);
        System.arraycopy(time, idx, timestamps.get(arrayIdx), elementIdx, inputRemaining);
        arrayCopy(
            value,
            bitMaps,
            results,
            destColumns,
            idx,
            arrayIdx,
            elementIdx,
            inputRemaining,
            resultsContainFailure);
        advanceRowCount(arrayIdx, elementIdx, inputRemaining);
        markNullBitmapRange(
            value,
            bitMaps,
            results,
            destColumns,
            idx,
            elementIdx,
            inputRemaining,
            arrayIdx,
            resultsContainFailure);
        recordWrittenSegment(destColumns, arrayIdx, elementIdx, inputRemaining);
        break;
      } else {
        // the remaining inputs cannot fit the last array, fill the last array and create a new
        // one and enter the next loop
        boolean resultsContainFailure =
            results != null && containsFailedStatus(results, idx, internalRemaining);
        System.arraycopy(time, idx, timestamps.get(arrayIdx), elementIdx, internalRemaining);
        arrayCopy(
            value,
            bitMaps,
            results,
            destColumns,
            idx,
            arrayIdx,
            elementIdx,
            internalRemaining,
            resultsContainFailure);
        advanceRowCount(arrayIdx, elementIdx, internalRemaining);
        markNullBitmapRange(
            value,
            bitMaps,
            results,
            destColumns,
            idx,
            elementIdx,
            internalRemaining,
            arrayIdx,
            resultsContainFailure);
        recordWrittenSegment(destColumns, arrayIdx, elementIdx, internalRemaining);
        idx += internalRemaining;
        checkExpansion();
      }
    }
    if (appendedBinaryBytes != null) {
      int columnCount = getColumnCount(destColumns);
      for (int position = 0; position < columnCount; position++) {
        long bytes = appendedBinaryBytes[position];
        if (bytes != 0) {
          memoryBinaryChunkSize[getColumnIndex(destColumns, position)] += bytes;
        }
      }
    }
    appendBlockCapacityHint = 0;
  }

  private synchronized boolean hasMatchingTabletBounds(long[] time, int start, int end) {
    int tabletRowCount = end - start;
    int targetRowStart = rowCount - tabletRowCount;
    return sorted
        && start < end
        && targetRowStart >= 0
        && time[start] == getTime(targetRowStart)
        && time[end - 1] == getTime(rowCount - 1);
  }

  // The caller holds the TVList monitor and query-list lock so row mapping and visibility are
  // stable.
  private boolean canOverwriteTablet(
      long[] time, Object[] value, int[] destColumns, int start, int end) {
    // Admission estimates indexed writes as appends because sorted rows do not map to a contiguous
    // physical suffix. Overwriting indexed cells would reserve append blocks that are never
    // created, so keep indexed writes on the append path to match the estimate.
    if (!hasMatchingTabletBounds(time, start, end)
        || indices != null
        || !queryContextSet.isEmpty()
        || getReferenceCount() != 0
        || timeDeletedCnt != 0
        || allValueColDeletedMap != null) {
      return false;
    }

    int targetRowStart = rowCount - (end - start);
    if (value != null) {
      int columnCount = getColumnCount(destColumns);
      for (int columnPosition = 0; columnPosition < columnCount; columnPosition++) {
        if (value[columnPosition] != null
            && values.get(getColumnIndex(destColumns, columnPosition)) == null) {
          return false;
        }
      }
    }
    for (int inputIndex = start + 1; inputIndex < end; inputIndex++) {
      // Duplicate timestamps rely on append order for last non-null value resolution.
      if (time[inputIndex] == time[inputIndex - 1]
          || time[inputIndex] != getTime(targetRowStart + inputIndex - start)) {
        return false;
      }
    }
    return true;
  }

  private long overwriteAlignedValues(
      Object[] value,
      BitMap[] bitMaps,
      int[] destColumns,
      int start,
      int end,
      TSStatus[] results,
      int targetRowStart) {
    long reclaimedBinaryBytes = 0;
    int columnCount = getColumnCount(destColumns);
    for (int columnPosition = 0; columnPosition < columnCount; columnPosition++) {
      if (value[columnPosition] != null) {
        int columnIndex = getColumnIndex(destColumns, columnPosition);
        BitMap inputNulls = bitMaps == null ? null : bitMaps[columnPosition];
        reclaimedBinaryBytes +=
            overwriteColumn(
                columnIndex,
                value[columnPosition],
                inputNulls,
                start,
                end,
                targetRowStart,
                results);
      }
    }
    return reclaimedBinaryBytes;
  }

  private long overwriteColumn(
      int columnIndex,
      Object input,
      BitMap inputNulls,
      int start,
      int end,
      int targetRowStart,
      TSStatus[] results) {
    long reclaimedBinaryBytes = 0;
    int tabletRowOffset = 0;
    while (tabletRowOffset < end - start) {
      int inputIndex = start + tabletRowOffset;
      int targetRowIndex = targetRowStart + tabletRowOffset;
      int valueIndex = getValueIndex(targetRowIndex);
      int blockLength =
          Math.min(end - start - tabletRowOffset, ARRAY_SIZE - valueIndex % ARRAY_SIZE);
      if ((inputNulls == null || !inputNulls.isRangeAnyMarked(inputIndex, blockLength))
          && (results == null || !containsFailedStatus(results, inputIndex, blockLength))) {
        reclaimedBinaryBytes +=
            overwriteValueRange(columnIndex, input, inputIndex, valueIndex, blockLength);
      } else {
        // Absent and failed cells preserve the prior value, matching duplicate-timestamp writes.
        for (int offset = 0; offset < blockLength; offset++) {
          int cellInputIndex = inputIndex + offset;
          if ((inputNulls == null || !inputNulls.isMarked(cellInputIndex))
              && (results == null || !containsFailedStatus(results, cellInputIndex, 1))) {
            reclaimedBinaryBytes +=
                overwriteValueRange(
                    columnIndex, input, cellInputIndex, getValueIndex(targetRowIndex + offset), 1);
          }
        }
      }
      tabletRowOffset += blockLength;
    }
    return reclaimedBinaryBytes;
  }

  private long overwriteValueRange(
      int columnIndex, Object input, int inputIndex, int valueIndex, int length) {
    int arrayIndex = valueIndex / ARRAY_SIZE;
    int elementIndex = valueIndex % ARRAY_SIZE;
    List<BitMap> columnBitMaps = bitMaps == null ? null : bitMaps.get(columnIndex);
    BitMap nulls = columnBitMaps == null ? null : columnBitMaps.get(arrayIndex);
    Object valueArray = values.get(columnIndex).get(arrayIndex);
    boolean openBlock = arrayIndex == timestamps.size() - 1;
    if (openBlock && blockLastRow[columnIndex] < elementIndex) {
      // Materialize the skipped prefix before advancing the open-block frontier.
      markNullRange(columnIndex, arrayIndex, blockLastRow[columnIndex], elementIndex);
      nulls = getBitMap(columnIndex, arrayIndex);
    }
    if (valueArray == null) {
      valueArray = getOrCreateValueArray(columnIndex, arrayIndex, 0);
      int liveBlockLength = Math.min(ARRAY_SIZE, rowCount - arrayIndex * ARRAY_SIZE);
      if (length < liveBlockLength) {
        // A previously absent block represents nulls at every visible position.
        nulls = getBitMap(columnIndex, arrayIndex);
        nulls.markRange(0, liveBlockLength);
        hasNull = true;
      }
    }

    long reclaimedBinaryBytes = 0;
    if (dataTypes.get(columnIndex).isBinary()) {
      Binary[] oldValues = (Binary[]) valueArray;
      Binary[] newValues = (Binary[]) input;
      for (int offset = 0; offset < length; offset++) {
        Binary oldValue = oldValues[elementIndex + offset];
        Binary newValue = newValues[inputIndex + offset];
        if (oldValue != null) {
          long oldValueSize = getBinarySize(oldValue);
          reclaimedBinaryBytes += oldValueSize;
          memoryBinaryChunkSize[columnIndex] -= oldValueSize;
        }
        if (newValue != null) {
          memoryBinaryChunkSize[columnIndex] += getBinarySize(newValue);
        }
      }
    }
    System.arraycopy(input, inputIndex, valueArray, elementIndex, length);
    if (nulls != null) {
      nulls.unmarkRange(elementIndex, length);
    }
    if (openBlock) {
      blockLastRow[columnIndex] = Math.max(blockLastRow[columnIndex], elementIndex + length);
    }
    return reclaimedBinaryBytes;
  }

  private int getColumnCount(int[] destColumns) {
    return destColumns == null ? values.size() : destColumns.length;
  }

  private static int getColumnIndex(int[] destColumns, int position) {
    return destColumns == null ? position : destColumns[position];
  }

  /** Advances the row count, recording the original row position when indices are materialized. */
  private void advanceRowCount(int arrayIndex, int elementIndex, int length) {
    if (indices == null) {
      rowCount += length;
      return;
    }
    int[] indexArray = indices.get(arrayIndex);
    for (int i = 0; i < length; i++) {
      indexArray[elementIndex + i] = rowCount++;
    }
  }

  private void markNullBitmapRange(
      Object[] inputValues,
      BitMap[] bitMaps,
      TSStatus[] results,
      int[] destColumns,
      int idx,
      int elementIdx,
      int len,
      int arrayIndex,
      boolean resultsContainFailure) {

    /* 1. Build result-level bitmap (1 = failure row) */
    BitMap resultBitMap =
        resultsContainFailure ? buildResultBitMap(results, idx, elementIdx, len) : null;

    int columnCount = getColumnCount(destColumns);
    for (int j = 0; j < columnCount; j++) {
      int columnIndex = getColumnIndex(destColumns, j);
      // A null value array represents an entirely null block, so no bitmap is needed until the
      // block receives its first non-null value.
      if (values.get(columnIndex).get(arrayIndex) == null) {
        continue;
      }

      /* Fast-path: column is entirely null */
      if (inputValues[j] == null) {
        getBitMap(columnIndex, arrayIndex).markRange(elementIdx, len);
        hasNull = true;
        continue;
      }

      /* 2.mask the column bitmap */
      if (bitMaps != null && bitMaps[j] != null && bitMaps[j].isRangeAnyMarked(idx, len)) {
        getBitMap(columnIndex, arrayIndex).merge(bitMaps[j], idx, elementIdx, len);
        hasNull = true;
      }

      /* 3. Overlay result bitmap (failure rows) */
      if (resultBitMap != null) {
        getBitMap(columnIndex, arrayIndex).merge(resultBitMap, elementIdx & 7, elementIdx, len);
        hasNull = true;
      }
    }
  }

  public static boolean containsFailedStatus(TSStatus[] results, int start, int length) {
    for (int i = start; i < start + length; i++) {
      if (results[i] != null && results[i].code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return true;
      }
    }
    return false;
  }

  public static byte[] buildResultBitMapBytes(
      TSStatus[] results, int idx, int elementIdx, int length) {
    int totalBits = (elementIdx & 7) + length;
    return Arrays.copyOf(
        buildResultBitMap(results, idx, elementIdx, length).getByteArray(), (totalBits + 7) >> 3);
  }

  private static BitMap buildResultBitMap(TSStatus[] results, int idx, int elementIdx, int length) {
    int start = elementIdx & 7;
    int totalBits = start + length;
    BitMap bitmap = BitMap.createBitMapDynamically(totalBits);

    if (results == null) {
      return bitmap;
    }

    for (int i = 0; i < length; i++) {
      if (results[idx + i] != null
          && results[idx + i].code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        bitmap.mark(start + i);
      }
    }
    return bitmap;
  }

  private void arrayCopy(
      Object[] value,
      BitMap[] bitMaps,
      TSStatus[] results,
      int[] destColumns,
      int idx,
      int arrayIndex,
      int elementIndex,
      int remaining,
      boolean resultsContainFailure) {
    int columnCount = getColumnCount(destColumns);
    for (int i = 0; i < columnCount; i++) {
      if (value[i] == null
          || !containsNonNullValue(bitMaps, results, i, idx, remaining, resultsContainFailure)) {
        continue;
      }
      int columnIndex = getColumnIndex(destColumns, i);
      Object targetArray = getOrCreateValueArray(columnIndex, arrayIndex, elementIndex);
      if (dataTypes.get(columnIndex).isBinary()) {
        BitMap inputBitMap = bitMaps == null ? null : bitMaps[i];
        Binary[] binaryValues = (Binary[]) targetArray;
        if ((inputBitMap == null || !inputBitMap.isRangeAnyMarked(idx, remaining))
            && !resultsContainFailure) {
          System.arraycopy(value[i], idx, targetArray, elementIndex, remaining);
        } else if (!resultsContainFailure) {
          // The retained Binary payload bytes are added once per append from the precomputed
          // totals, so this path only has to mask bitmap-marked cells. Copy first, then null the
          // marked cells: a tablet usually marks a minority of rows, so this avoids testing the
          // bitmap for every row.
          System.arraycopy(value[i], idx, targetArray, elementIndex, remaining);
          nullMarkedCells(binaryValues, elementIndex, inputBitMap, idx, remaining);
        } else {
          Binary[] inputValues = (Binary[]) value[i];
          for (int valueIndex = 0; valueIndex < remaining; valueIndex++) {
            int inputIndex = idx + valueIndex;
            boolean isNull = inputBitMap != null && inputBitMap.isMarked(inputIndex);
            boolean isFailed =
                results != null
                    && results[inputIndex] != null
                    && results[inputIndex].code != TSStatusCode.SUCCESS_STATUS.getStatusCode();
            binaryValues[elementIndex + valueIndex] =
                isNull || isFailed ? null : inputValues[inputIndex];
          }
        }
      } else {
        System.arraycopy(value[i], idx, targetArray, elementIndex, remaining);
      }
    }
  }

  /** Sets the cells whose bit is marked in the input bitmap to null. */
  private static void nullMarkedCells(
      Binary[] target, int targetStart, BitMap bitMap, int sourceStart, int length) {
    byte[] bits = bitMap.getByteArray();
    int end = sourceStart + length;
    int firstByte = sourceStart >>> 3;
    int lastByte = Math.min((end - 1) >>> 3, bits.length - 1);
    for (int byteIndex = firstByte; byteIndex <= lastByte; byteIndex++) {
      int value = bits[byteIndex] & 0xFF;
      if (byteIndex == firstByte) {
        value &= (0xFF << (sourceStart & 7)) & 0xFF;
      }
      if (byteIndex == lastByte && (end & 7) != 0) {
        value &= (1 << (end & 7)) - 1;
      }
      while (value != 0) {
        int bit = Integer.numberOfTrailingZeros(value);
        target[targetStart + (byteIndex << 3) + bit - sourceStart] = null;
        value &= value - 1;
      }
    }
  }

  private static boolean containsNonNullValue(
      BitMap[] bitMaps,
      TSStatus[] results,
      int columnIndex,
      int start,
      int length,
      boolean resultsContainFailure) {
    if (length <= 0) {
      return true;
    }
    BitMap bitMap = bitMaps == null ? null : bitMaps[columnIndex];
    if (!resultsContainFailure) {
      // Without failures a position is null exactly when its bitmap bit is set, so the range has
      // a non-null value unless every bit is marked. isRangeAllMarked scans bytes, not rows.
      return bitMap == null || !bitMap.isRangeAllMarked(start, length);
    }
    if (bitMap != null && bitMap.isRangeAllMarked(start, length)) {
      return false;
    }
    for (int i = start; i < start + length; i++) {
      boolean isNull =
          (bitMap != null && bitMap.isMarked(i))
              || (results[i] != null
                  && results[i].code != TSStatusCode.SUCCESS_STATUS.getStatusCode());
      if (!isNull) {
        return true;
      }
    }
    return false;
  }

  private Object getOrCreateValueArray(int columnIndex, int arrayIndex, int elementIndex) {
    List<Object> columnValues = values.get(columnIndex);
    Object valueArray = columnValues.get(arrayIndex);
    if (valueArray == null) {
      // The slot is about to be backed by the container array, so the container grows.
      long previousContainerCost = containerRamCost(columnValues);
      valueArray = getPrimitiveArraysByType(dataTypes.get(columnIndex));
      columnValues.set(arrayIndex, valueArray);
      updateStructureRamCost(previousContainerCost, columnValues);
      if (arrayIndex == timestamps.size() - 1) {
        markTouched(columnIndex);
      }
      materializedValueArrayCounts[columnIndex]++;
      materializedValueArrayMemCost += primitiveArrayMemCost(dataTypes.get(columnIndex));
      if (elementIndex > 0) {
        // The column skipped the rows before its first value in this block.
        getBitMap(columnIndex, arrayIndex).markRange(0, elementIndex);
        hasNull = true;
      }
    }
    return valueArray;
  }

  private BitMap getBitMap(int columnIndex, int arrayIndex) {
    List<Object> columnValues = values.get(columnIndex);
    if (columnValues == null) {
      throw new IllegalStateException(
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_MARK_NULL_VALUE_2893628E,
              columnIndex));
    }

    // init BitMaps if doesn't have
    if (bitMaps == null) {
      List<List<BitMap>> localBitMaps = new ArrayList<>(dataTypes.size());
      for (int i = 0; i < dataTypes.size(); i++) {
        localBitMaps.add(null);
      }
      bitMaps = localBitMaps;
      invalidateStructureRamCost();
    }

    // if the bitmap in columnIndex is null, init the bitmap of this column from the beginning
    if (bitMaps.get(columnIndex) == null) {
      // A bitmap column is mostly null, so its slots stay implicit like the value slots do.
      bitMaps.set(columnIndex, new LazyBlockList<>(columnValues.size(), appendBlockCapacityHint));
      invalidateStructureRamCost();
    }

    // if the bitmap in arrayIndex is null, init the bitmap
    if (bitMaps.get(columnIndex).get(arrayIndex) == null) {
      long previousContainerCost = containerRamCost(bitMaps.get(columnIndex));
      bitMaps.get(columnIndex).set(arrayIndex, BitMap.createBitMapDynamically(ARRAY_SIZE));
      updateStructureRamCost(previousContainerCost, bitMaps.get(columnIndex));
      materializedBitmapMemoryCost += bitmapRamCost();
    }

    return bitMaps.get(columnIndex).get(arrayIndex);
  }

  private boolean markNullValue(int columnIndex, int arrayIndex, int elementIndex) {
    hasNull = true;
    List<Object> columnValues = values.get(columnIndex);
    if (columnValues == null || columnValues.get(arrayIndex) == null) {
      return false;
    }
    // mark the null value in the current bitmap
    BitMap bitMap = getBitMap(columnIndex, arrayIndex);
    if (bitMap.isMarked(elementIndex)) {
      return false;
    } else {
      bitMap.mark(elementIndex);
      return true;
    }
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.VECTOR;
  }

  @Override
  public synchronized RamInfo calculateRamSize() {
    return new RamInfo(
        timestamps.size(),
        alignedTvListArrayMemCost(),
        getRamSize(),
        rowCount,
        new ArrayList<>(dataTypes));
  }

  public synchronized RamInfo calculateRamSize(Set<Integer> columnsToClone) {
    return new RamInfo(
        timestamps.size(),
        alignedTvListArrayMemCost(columnsToClone),
        getRamSize(columnsToClone),
        rowCount,
        new ArrayList<>(dataTypes));
  }

  public synchronized long getRamSize() {
    return getArrayRamSize() + getStructureRamSize();
  }

  /** Arrays and bitmaps, excluding the containers that own them. */
  public synchronized long getArrayRamSize() {
    return (long) timestamps.size() * alignedTvListArrayMemCostWithoutPrimitiveArrays()
        + materializedValueArrayMemCost
        + materializedBitmapMemoryCost;
  }

  public synchronized long getStructureRamSize() {
    if (structureRamCostDirty) {
      structureRamCost = calculateContainerRamCost(null);
      structureRamCostDirty = false;
    }
    return structureRamCost;
  }

  /** Mark the cached container cost stale after a structural change. */
  private void invalidateStructureRamCost() {
    structureRamCostDirty = true;
  }

  public synchronized boolean isRamSizeAccounted() {
    return ramSizeAccounted;
  }

  public synchronized long getAccountedArrayRamSize() {
    return accountedArrayRamSize;
  }

  public synchronized long getAccountedStructureRamSize() {
    return accountedStructureRamSize;
  }

  /**
   * Records the array and structure RAM sizes (in bytes) that have already been reconciled into the
   * owning MemTable's WriteMemoryBlocks.
   *
   * @param arrayRamSize non-negative accounted array RAM size in bytes
   * @param structureRamSize non-negative accounted structure RAM size in bytes
   * @throws IllegalArgumentException if either size is negative
   */
  public synchronized void setAccountedRamSize(long arrayRamSize, long structureRamSize) {
    if (arrayRamSize < 0 || structureRamSize < 0) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_NEGATIVE_ACCOUNTED_RAM_IN_BYTES_ARRAY_ARG_STRUCTURE_ARG_6F6C5A6B,
              arrayRamSize,
              structureRamSize));
    }
    this.accountedArrayRamSize = arrayRamSize;
    this.accountedStructureRamSize = structureRamSize;
    this.ramSizeAccounted = true;
  }

  public synchronized long getRamSize(Set<Integer> columnsToClone) {
    long size =
        (long) timestamps.size() * alignedTvListArrayMemCostWithoutPrimitiveArrays(columnsToClone);
    for (int i = 0; i < dataTypes.size(); i++) {
      if (columnsToClone != null && !columnsToClone.contains(i)) {
        continue;
      }
      TSDataType dataType = dataTypes.get(i);
      if (dataType != null) {
        size += (long) materializedValueArrayCounts[i] * primitiveArrayMemCost(dataType);
      }
    }
    return size
        + calculateBitmapRamCost(bitMaps, columnsToClone)
        + calculateContainerRamCost(columnsToClone);
  }

  /** One-time container cost; materialized arrays are charged separately. */
  long calculateContainerRamCost(Set<Integer> retainedColumns) {
    long size = 0;

    size += listRamCostWithReferences(dataTypes);
    size += RamUsageEstimator.sizeOfObjectArray(columnTypes.length);
    size += RamUsageEstimator.sizeOfLongArray(memoryBinaryChunkSize.length);
    size += RamUsageEstimator.sizeOfIntArray(materializedValueArrayCounts.length);
    size += RamUsageEstimator.sizeOfIntArray(blockLastRow.length);
    size += touchedColumns.ramBytesUsed();
    size += listRamCostWithoutReferences(timestamps);
    if (indices != null) {
      size += listRamCostWithoutReferences(indices);
    }

    size += listRamCostWithReferences(values);
    for (int i = 0; i < values.size(); i++) {
      if (retainedColumns != null && !retainedColumns.contains(i)) {
        continue;
      }
      List<Object> columnValues = values.get(i);
      if (columnValues != null) {
        size += containerRamCost(columnValues);
      }
    }

    if (bitMaps != null) {
      size += listRamCostWithReferences(bitMaps);
      for (int i = 0; i < bitMaps.size(); i++) {
        if (retainedColumns != null && !retainedColumns.contains(i)) {
          continue;
        }
        List<BitMap> columnBitMaps = bitMaps.get(i);
        if (columnBitMaps != null) {
          size += containerRamCost(columnBitMaps);
        }
      }
    }
    if (segmentMovedMap != null) {
      size += segmentMovedMap.ramBytesUsed();
    }
    if (timeColDeletedMap != null) {
      size += timeColDeletedMap.ramBytesUsed();
    }
    if (allValueColDeletedMap != null) {
      size += allValueColDeletedMap.ramBytesUsed();
    }
    return size;
  }

  /** Retained memory of one column container. */
  private long containerRamCost(List<?> container) {
    if (container instanceof LazyBlockList) {
      return ((LazyBlockList<?>) container).ramCost();
    }
    return listRamCostWithReferences(container);
  }

  /** Adjusts a valid cached container cost after one slot materialized. */
  private void updateStructureRamCost(long previousContainerCost, List<?> container) {
    if (!structureRamCostDirty) {
      structureRamCost += containerRamCost(container) - previousContainerCost;
    }
  }

  static long listRamCostWithReferences(List<?> list) {
    return MemoryEstimationHelper.ARRAY_LIST_INSTANCE_SIZE
        + RamUsageEstimator.sizeOfObjectArray(list.size());
  }

  static long listRamCostWithoutReferences(List<?> list) {
    return MemoryEstimationHelper.ARRAY_LIST_INSTANCE_SIZE
        + (list.isEmpty() ? 0 : RamUsageEstimator.sizeOfObjectArray(0));
  }

  private static long calculateBitmapRamCost(
      List<List<BitMap>> bitMaps, Set<Integer> columnsToClone) {
    if (bitMaps == null) {
      return 0;
    }
    long size = 0;
    for (int i = 0, length = bitMaps.size(); i < length; i++) {
      if (columnsToClone != null && !columnsToClone.contains(i)) {
        continue;
      }
      List<BitMap> columnBitMaps = bitMaps.get(i);
      if (columnBitMaps == null) {
        continue;
      }
      // The reference array of the bitmap column is charged by calculateContainerRamCost.
      for (BitMap bitMap : columnBitMaps) {
        if (bitMap != null) {
          size += bitMap.ramBytesUsed();
        }
      }
    }
    return size;
  }

  /**
   * Get the single alignedTVList array mem cost by give types.
   *
   * @param types the types in the vector
   * @return AlignedTvListArrayMemSize
   */
  public static long alignedTvListArrayMemCost(
      TSDataType[] types, TsTableColumnCategory[] columnCategories) {

    int measurementColumnNum = 0;
    long size = 0;
    // value array mem size
    for (int i = 0; i < types.length; i++) {
      TSDataType type = types[i];
      if (type != null
          && (columnCategories == null || columnCategories[i] == TsTableColumnCategory.FIELD)) {
        size += (long) ARRAY_SIZE * (long) type.getDataTypeSize();
        measurementColumnNum++;
      }
    }
    // size is 0 when all types are null
    if (size == 0) {
      return size;
    }
    return NEW_BLOCK_BASE_BYTES
        + size
        + (long) measurementColumnNum * (NUM_BYTES_ARRAY_HEADER + NUM_BYTES_OBJECT_REF);
  }

  /**
   * Get the single alignedTVList array mem cost by give types.
   *
   * @return AlignedTvListArrayMemSize
   */
  public long alignedTvListArrayMemCost(Set<Integer> columnsToClone) {
    long size = 0;
    int retainedColumnNum = 0;
    // value array mem size
    for (int column = 0; column < dataTypes.size(); column++) {
      if (columnsToClone != null && !columnsToClone.contains(column)) {
        continue;
      }
      TSDataType type = dataTypes.get(column);
      if (type != null && values.get(column) != null) {
        retainedColumnNum++;
        size += (long) PrimitiveArrayManager.ARRAY_SIZE * (long) type.getDataTypeSize();
      }
    }

    return NEW_BLOCK_BASE_BYTES
        + size
        + (indices != null ? (long) ARRAY_SIZE * Integer.BYTES : 0)
        + (long) retainedColumnNum * (NUM_BYTES_ARRAY_HEADER + NUM_BYTES_OBJECT_REF);
  }

  public long alignedTvListArrayMemCostWithoutPrimitiveArrays() {
    return arrayMemCostWithoutPrimitiveArraysAndIndex
        + (indices != null ? (long) PrimitiveArrayManager.ARRAY_SIZE * Integer.BYTES : 0);
  }

  private long alignedTvListArrayMemCostWithoutPrimitiveArrays(Set<Integer> retainedColumns) {
    long size = alignedTvListArrayMemCost(retainedColumns);
    for (int i = 0; i < dataTypes.size(); i++) {
      TSDataType dataType = dataTypes.get(i);
      if (dataType != null
          && values.get(i) != null
          && (retainedColumns == null || retainedColumns.contains(i))) {
        size -= valueListArrayMemCost(dataType);
      }
    }
    return size;
  }

  private void refreshArrayMemCostWithoutPrimitiveArrays() {
    long size = alignedTvListArrayMemCost();
    if (indices != null) {
      size -= (long) PrimitiveArrayManager.ARRAY_SIZE * Integer.BYTES;
    }
    for (int i = 0; i < dataTypes.size(); i++) {
      TSDataType dataType = dataTypes.get(i);
      if (dataType != null && values.get(i) != null) {
        size -= valueListArrayMemCost(dataType);
      }
    }
    arrayMemCostWithoutPrimitiveArraysAndIndex = size;
  }

  public static long alignedTvListArrayMemCostWithoutPrimitiveArrays(
      TSDataType[] types, TsTableColumnCategory[] columnCategories) {
    long size = alignedTvListArrayMemCost(types, columnCategories);
    for (int i = 0; i < types.length; i++) {
      TSDataType dataType = types[i];
      if (dataType != null
          && (columnCategories == null || columnCategories[i] == TsTableColumnCategory.FIELD)) {
        size -= valueListArrayMemCost(dataType);
      }
    }
    return size;
  }

  public long alignedTvListArrayMemCost() {
    return alignedTvListArrayMemCost((Set<Integer>) null);
  }

  /**
   * Get the single column array mem cost by give type.
   *
   * @param type the type of the value column
   * @return valueListArrayMemCost
   */
  public static long valueListArrayMemCost(TSDataType type) {
    // Charge the reference only after the value array is materialized. Null historical
    // placeholders do not contribute to write-memory accounting.
    return primitiveArrayMemCost(type) + NUM_BYTES_OBJECT_REF;
  }

  public static long primitiveArrayMemCost(TSDataType type) {
    // value array payload and header
    return (long) PrimitiveArrayManager.ARRAY_SIZE * (long) type.getDataTypeSize()
        + NUM_BYTES_ARRAY_HEADER;
  }

  public static long bitmapRamCost() {
    return BITMAP_RAM_COST;
  }

  public static long bitmapReferenceRamCost() {
    return NUM_BYTES_OBJECT_REF;
  }

  /** Build TsBlock by column. */
  @SuppressWarnings("java:S6541")
  public TsBlock buildTsBlock(
      int floatPrecision,
      List<TSEncoding> encodingList,
      List<TimeRange> timeColumnDeletion,
      List<List<TimeRange>> deletionList,
      boolean ignoreAllNullRows) {
    TsBlockBuilder builder = new TsBlockBuilder(dataTypes);
    // Time column
    TimeColumnBuilder timeBuilder = builder.getTimeColumnBuilder();
    int validRowCount = 0;

    // duplicated time or deleted time are all invalid, true if we don't need this row
    boolean[] timeInvalidInfo = null;
    int[] deleteCursor = {0};
    // time column
    for (int sortedRowIndex = 0; sortedRowIndex < rowCount; sortedRowIndex++) {
      // skip empty row
      if (allValueColDeletedMap != null
          && allValueColDeletedMap.isMarked(getValueIndex(sortedRowIndex))) {
        continue;
      }
      if (isTimeDeleted(sortedRowIndex)) {
        continue;
      }
      int nextRowIndex = sortedRowIndex + 1;
      while (nextRowIndex < rowCount
          && ((allValueColDeletedMap != null
                  && allValueColDeletedMap.isMarked(getValueIndex(nextRowIndex)))
              || (isTimeDeleted(nextRowIndex)))) {
        nextRowIndex++;
      }
      long timestamp = getTime(sortedRowIndex);
      if ((nextRowIndex == rowCount || timestamp != getTime(nextRowIndex))
          && !isPointDeleted(timestamp, timeColumnDeletion, deleteCursor)) {
        timeBuilder.writeLong(getTime(sortedRowIndex));
        validRowCount++;
      } else {
        if (Objects.isNull(timeInvalidInfo)) {
          timeInvalidInfo = new boolean[rowCount];
        }
        timeInvalidInfo[sortedRowIndex] = true;
      }
      sortedRowIndex = nextRowIndex - 1;
    }

    boolean[] hasAnyNonNullValue = new boolean[validRowCount];
    int columnCount = dataTypes.size();
    int currentWriteRowIndex;
    // value columns
    for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      deleteCursor = new int[] {0};
      // Pair of Time and Index
      Pair<Long, Integer> lastValidPointIndexForTimeDupCheck = null;
      if (Objects.nonNull(timeInvalidInfo)) {
        lastValidPointIndexForTimeDupCheck = new Pair<>(Long.MIN_VALUE, null);
      }
      ColumnBuilder valueBuilder = builder.getColumnBuilder(columnIndex);
      TypeServices.ArrayValueColumnWriter valueWriter =
          TypeServices.StorageEngine.ARRAY_VALUE_COLUMN_WRITER_SERVICE.call(
              Type.fromTsDataType(dataTypes.get(columnIndex)));
      currentWriteRowIndex = 0;
      for (int sortedRowIndex = 0; sortedRowIndex < rowCount; sortedRowIndex++) {
        // skip empty row
        if ((allValueColDeletedMap != null
                && allValueColDeletedMap.isMarked(getValueIndex(sortedRowIndex)))
            || (isTimeDeleted(sortedRowIndex))) {
          continue;
        }
        // skip time duplicated or totally deleted rows
        if (Objects.nonNull(timeInvalidInfo)) {
          if (!isNullValue(getValueIndex(sortedRowIndex), columnIndex)) {
            lastValidPointIndexForTimeDupCheck.left = getTime(sortedRowIndex);
            lastValidPointIndexForTimeDupCheck.right = getValueIndex(sortedRowIndex);
          }
          if (timeInvalidInfo[sortedRowIndex]) {
            continue;
          }
        }
        // The part of code solves the following problem:
        // Time: 1,2,2,3
        // Value: 1,2,null,null
        // When rowIndex:1, pair(min,null), timeDuplicateInfo:false, write(T:1,V:1)
        // When rowIndex:2, pair(2,2), timeDuplicateInfo:true, skip writing value
        // When rowIndex:3, pair(2,2), timeDuplicateInfo:false, T:2==pair.left:2, write(T:2,V:2)
        // When rowIndex:4, pair(2,2), timeDuplicateInfo:false, T:3!=pair.left:2, write(T:3,V:null)
        int originRowIndex;
        if (Objects.nonNull(lastValidPointIndexForTimeDupCheck)
            && (getTime(sortedRowIndex) == lastValidPointIndexForTimeDupCheck.left)) {
          originRowIndex = lastValidPointIndexForTimeDupCheck.right;
        } else {
          originRowIndex = getValueIndex(sortedRowIndex);
        }
        if (isNullValue(originRowIndex, columnIndex)
            || isPointDeleted(
                getTime(sortedRowIndex),
                Objects.isNull(deletionList) ? null : deletionList.get(columnIndex),
                deleteCursor)) {
          valueBuilder.appendNull();
          currentWriteRowIndex++;
          continue;
        }
        hasAnyNonNullValue[currentWriteRowIndex++] = true;
        int arrayIndex = originRowIndex / ARRAY_SIZE;
        int elementIndex = originRowIndex % ARRAY_SIZE;
        valueWriter.write(
            valueBuilder,
            values.get(columnIndex).get(arrayIndex),
            elementIndex,
            floatPrecision,
            encodingList.get(columnIndex));
      }
    }
    builder.declarePositions(validRowCount);
    TsBlock tsBlock = builder.build();
    if (!ignoreAllNullRows || !needRebuildTsBlock(hasAnyNonNullValue)) {
      return tsBlock;
    } else {
      // if exist all null rows, at most have validRowCount - 1 valid rows
      return reBuildTsBlock(hasAnyNonNullValue, validRowCount, columnCount, tsBlock);
    }
  }

  // existing any all null row should rebuild the tsblock
  private boolean needRebuildTsBlock(boolean[] hasAnyNonNullValue) {
    for (boolean b : hasAnyNonNullValue) {
      if (!b) {
        return true;
      }
    }
    return false;
  }

  private TsBlock reBuildTsBlock(
      boolean[] hasAnyNonNullValue,
      int previousValidRowCount,
      int columnCount,
      TsBlock previousTsBlock) {
    TsBlockBuilder builder = new TsBlockBuilder(previousValidRowCount - 1, dataTypes);
    TimeColumnBuilder timeColumnBuilder = builder.getTimeColumnBuilder();
    Column timeColumn = previousTsBlock.getTimeColumn();
    for (int i = 0; i < previousValidRowCount; i++) {
      if (hasAnyNonNullValue[i]) {
        timeColumnBuilder.writeLong(timeColumn.getLong(i));
        builder.declarePosition();
      }
    }

    for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      ColumnBuilder columnBuilder = builder.getColumnBuilder(columnIndex);
      Column column = previousTsBlock.getColumn(columnIndex);
      for (int i = 0; i < previousValidRowCount; i++) {
        if (hasAnyNonNullValue[i]) {
          if (column.isNull(i)) {
            columnBuilder.appendNull();
          } else {
            columnBuilder.write(column, i);
          }
        }
      }
    }
    return builder.build();
  }

  protected void writeValidValuesIntoTsBlock(
      TsBlockBuilder builder,
      int floatPrecision,
      TSEncoding encoding,
      List<TimeRange> deletionList) {
    throw new UnsupportedOperationException(ERR_DATATYPE_NOT_CONSISTENT);
  }

  // Active columns are in physical order. Older lists may predate some trailing columns.
  private int getWALColumnCount(int[] activeColumns) {
    if (activeColumns == null) {
      return dataTypes.size();
    }
    int count = Math.min(activeColumns.length, dataTypes.size());
    while (count > 0 && activeColumns[count - 1] >= dataTypes.size()) {
      count--;
    }
    return count;
  }

  @Override
  public int serializedSize() {
    return serializedSize(null);
  }

  public int serializedSize(int[] activeColumns) {
    int columnCount = getWALColumnCount(activeColumns);
    int size = (1 + columnCount) * Byte.BYTES + 2 * Integer.BYTES;
    // time
    size += rowCount * Long.BYTES;
    // value
    for (int position = 0; position < columnCount; ++position) {
      int columnIndex = getColumnIndex(activeColumns, position);
      Type type = Type.fromTsDataType(dataTypes.get(columnIndex));
      size +=
          TypeServices.StorageEngine.SEGMENTED_ARRAY_SERIALIZED_SIZE_SERVICE
              .call(type)
              .calculate(values.get(columnIndex), rowCount, ARRAY_SIZE);
    }
    // bitmap
    size += rowCount * columnCount * Byte.BYTES;

    // have timeColDeletedMap
    size += Byte.BYTES;
    if (timeColDeletedMap != null) {
      // A deletion may have happened before later rows were appended.
      size += Integer.BYTES + BitMap.getSizeOfBytes(rowCount);
    }
    return size;
  }

  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    serializeToWAL(buffer, null);
  }

  // Keep the timestamp order and the physical row mapping stable against concurrent sort().
  public synchronized void serializeToWAL(IWALByteBufferView buffer, int[] activeColumns) {
    WALWriteUtils.write(TSDataType.VECTOR, buffer);
    int columnCount = getWALColumnCount(activeColumns);
    buffer.putInt(columnCount);
    for (int position = 0; position < columnCount; ++position) {
      buffer.put(dataTypes.get(getColumnIndex(activeColumns, position)).serialize());
    }
    buffer.putInt(rowCount);
    // time
    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
      buffer.putLong(getTime(rowIndex));
    }
    // Sorting puts timestamps in logical order while values remain in physical order. Serializing
    // value arrays directly would pair timestamps with the wrong cells, so indexed lists serialize
    // each value through getValueIndex(row).
    for (int position = 0; position < columnCount; ++position) {
      int columnIndex = getColumnIndex(activeColumns, position);
      Type type = Type.fromTsDataType(dataTypes.get(columnIndex));
      List<Object> arrays = values.get(columnIndex);
      if (indices == null) {
        TypeServices.StorageEngine.ALIGNED_WAL_BATCH_WRITER_SERVICE
            .call(type)
            .write(this, columnIndex, arrays, rowCount, buffer);
      } else {
        TypeServices.WALColumnWriter writer =
            TypeServices.StorageEngine.WAL_ARRAY_WRITER_SERVICE.call(type);
        for (int row = 0; row < rowCount; row++) {
          int valueIndex = getValueIndex(row);
          int offset = valueIndex % ARRAY_SIZE;
          writer.write(arrays.get(valueIndex / ARRAY_SIZE), buffer, offset, offset + 1);
          WALWriteUtils.write(isNullValue(valueIndex, columnIndex), buffer);
        }
      }
    }

    if (timeColDeletedMap != null) {
      buffer.put((byte) 1);
      byte[] deletions = getTimeDeletionBytesForWAL();
      WALWriteUtils.write(deletions.length, buffer);
      buffer.put(deletions);
    } else {
      buffer.put((byte) 0);
    }
  }

  private byte[] getTimeDeletionBytesForWAL() {
    if (indices == null) {
      byte[] bytes = timeColDeletedMap.getByteArray();
      int length = BitMap.getSizeOfBytes(rowCount);
      return bytes.length == length ? bytes : Arrays.copyOf(bytes, length);
    }
    BitMap deletions = new BitMap(rowCount);
    for (int row = 0; row < rowCount; row++) {
      if (isTimeDeleted(row)) {
        deletions.mark(row);
      }
    }
    return deletions.getByteArray();
  }

  @SuppressWarnings("java:S6541")
  public static AlignedTVList deserialize(DataInputStream stream) throws IOException {
    TSDataType dataType = ReadWriteIOUtils.readDataType(stream);
    if (dataType != TSDataType.VECTOR) {
      throw new UnSupportedDataTypeException(DataNodeMiscMessages.UNSUPPORTED_DATA_TYPE + dataType);
    }
    int dataTypeNum = stream.readInt();
    List<TSDataType> dataTypes = new ArrayList<>(dataTypeNum);
    for (int columnIndex = 0; columnIndex < dataTypeNum; ++columnIndex) {
      dataTypes.add(ReadWriteIOUtils.readDataType(stream));
    }

    int rowCount = stream.readInt();
    // time
    long[] times = new long[rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
      times[rowIndex] = stream.readLong();
    }
    // read value and bitmap by column
    Object[] values = new Object[dataTypeNum];
    BitMap[] bitMaps = new BitMap[dataTypeNum];
    for (int columnIndex = 0; columnIndex < dataTypeNum; ++columnIndex) {
      BitMap bitMap = new BitMap(rowCount);
      Type type = Type.fromTsDataType(dataTypes.get(columnIndex));
      Object valuesOfOneColumn =
          TypeServices.StorageEngine.PRIMITIVE_ARRAY_ALLOCATOR_SERVICE.call(type).apply(rowCount);
      TypeServices.DecodedArrayValueReader valueReader =
          TypeServices.StorageEngine.DECODED_ARRAY_VALUE_READER_SERVICE.call(type);
      for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        valueReader.read(valuesOfOneColumn, rowIndex, stream);
        if (ReadWriteIOUtils.readBool(stream)) {
          bitMap.mark(rowIndex);
        }
      }
      values[columnIndex] = valuesOfOneColumn;
      bitMaps[columnIndex] = bitMap;
    }

    AlignedTVList tvList = AlignedTVList.newAlignedList(new ArrayList<>(dataTypes));
    tvList.putAlignedValues(times, values, bitMaps, 0, rowCount, null);

    boolean hasTimeColDeletedMap = stream.read() == 1;
    if (hasTimeColDeletedMap) {
      int length = stream.readInt();
      // Older snapshots can end the bitmap at the last deletion. Appended rows are live.
      byte[] bytes = new byte[Math.max(length, BitMap.getSizeOfBytes(rowCount))];
      stream.readFully(bytes, 0, length);
      tvList.timeColDeletedMap = new BitMap(rowCount, bytes);
      // The initial append included deleted rows. Restore the count and live time bounds together.
      tvList.minTime = Long.MAX_VALUE;
      tvList.maxTime = Long.MIN_VALUE;
      for (int row = 0; row < rowCount; row++) {
        if (tvList.timeColDeletedMap.isMarked(row)) {
          tvList.timeDeletedCnt++;
        } else {
          tvList.minTime = Math.min(tvList.minTime, times[row]);
          tvList.maxTime = Math.max(tvList.maxTime, times[row]);
        }
      }
    }

    tvList.setAccountedRamSize(tvList.getArrayRamSize(), tvList.getStructureRamSize());
    return tvList;
  }

  public BitMap getTimeColDeletedMap() {
    return timeColDeletedMap;
  }

  /**
   * @param rowIndex should be the sorted index.
   */
  public boolean isTimeDeleted(int rowIndex) {
    return isTimeDeleted(rowIndex, true);
  }

  public boolean isTimeDeleted(int index, boolean needConvertIndex) {
    int bitmapIndex = needConvertIndex ? getValueIndex(index) : index;
    if (timeColDeletedMap == null || timeColDeletedMap.getSize() <= bitmapIndex) {
      return false;
    }
    return timeColDeletedMap.isMarked(bitmapIndex);
  }

  public BitMap getAllValueColDeletedMap() {
    return getAllValueColDeletedMap(rowCount);
  }

  /**
   * Whether any row retains a value in at least one column, i.e. whether {@link
   * #getAllValueColDeletedMap()} would be {@code null} or not all marked. Callers that only need
   * that yes/no answer avoid building the row bitmap; a column block with a value and no null
   * marker proves the answer immediately.
   */
  public boolean hasAnyNonNullValue() {
    if (rowCount <= 0) {
      return false;
    }
    int blockCount = (rowCount + ARRAY_SIZE - 1) / ARRAY_SIZE;
    // The open block may hold an implicitly null tail, which is limited to blockLastRow.
    int openBlockIndex = timestamps.size() - 1;
    for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
      List<Object> columnValues = values.get(columnIndex);
      if (columnValues == null) {
        continue;
      }
      List<BitMap> columnBitMaps = bitMaps == null ? null : bitMaps.get(columnIndex);
      for (int blockIndex = 0; blockIndex < blockCount; blockIndex++) {
        if (columnValues.get(blockIndex) == null) {
          continue;
        }
        int blockRows = Math.min(rowCount - blockIndex * ARRAY_SIZE, ARRAY_SIZE);
        int materializedRows =
            blockIndex == openBlockIndex && isTouched(columnIndex)
                ? Math.min(blockLastRow[columnIndex], blockRows)
                : blockRows;
        if (materializedRows <= 0) {
          continue;
        }
        BitMap bitMap = columnBitMaps == null ? null : columnBitMaps.get(blockIndex);
        if (bitMap == null || !bitMap.isRangeAllMarked(0, materializedRows)) {
          return true;
        }
      }
    }
    return false;
  }

  public BitMap getAllValueColDeletedMap(int rowCount) {
    if (rowCount <= 0) {
      return null;
    }

    int blockCount = (rowCount + ARRAY_SIZE - 1) / ARRAY_SIZE;
    // Never materialize implicit tails here: the query thread races with flush and release.
    int openBlockIndex = timestamps.size() - 1;
    int openBlockRows =
        openBlockIndex < 0 || openBlockIndex >= blockCount
            ? 0
            : Math.min(rowCount - openBlockIndex * ARRAY_SIZE, ARRAY_SIZE);

    // One dense column proves every row has a value.
    for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
      List<Object> columnValues = values.get(columnIndex);
      if (columnValues == null) {
        continue;
      }
      List<BitMap> columnBitMaps = bitMaps == null ? null : bitMaps.get(columnIndex);
      boolean columnHasNoNull = true;
      for (int blockIndex = 0; blockIndex < blockCount; blockIndex++) {
        if (columnValues.get(blockIndex) == null
            || (columnBitMaps != null && columnBitMaps.get(blockIndex) != null)) {
          columnHasNoNull = false;
          break;
        }
      }
      if (columnHasNoNull
          && openBlockRows > 0
          && isTouched(columnIndex)
          && blockLastRow[columnIndex] < openBlockRows) {
        // The open block still has an implicit null tail for this column.
        columnHasNoNull = false;
      }
      if (columnHasNoNull) {
        return null;
      }
    }

    byte[] rowBitsArr = new byte[(rowCount + Byte.SIZE - 1) / Byte.SIZE];
    Arrays.fill(rowBitsArr, (byte) 0xFF);
    for (int blockIndex = 0; blockIndex < blockCount; blockIndex++) {
      int row = blockIndex * ARRAY_SIZE;
      int byteIndex = row / Byte.SIZE;
      int rowsInBlock = Math.min(rowCount - row, ARRAY_SIZE);
      int byteCount = (rowsInBlock + Byte.SIZE - 1) / Byte.SIZE;
      boolean openBlock = blockIndex == openBlockIndex;
      for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
        List<Object> columnValues = values.get(columnIndex);
        if (columnValues == null || columnValues.get(blockIndex) == null) {
          continue;
        }

        List<BitMap> columnBitMaps = bitMaps == null ? null : bitMaps.get(columnIndex);
        BitMap bitMap = columnBitMaps == null ? null : columnBitMaps.get(blockIndex);
        // Closed blocks are fully materialized; the open block only up to blockLastRow.
        int materializedRows =
            openBlock && isTouched(columnIndex)
                ? Math.min(blockLastRow[columnIndex], rowsInBlock)
                : rowsInBlock;
        if (bitMap == null && materializedRows == rowsInBlock) {
          // No row of this block is null in this column.
          Arrays.fill(rowBitsArr, byteIndex, byteIndex + byteCount, (byte) 0x00);
          break;
        }

        byte[] bitMapBytes = bitMap == null ? null : bitMap.getByteArray();
        int fullBytes = materializedRows / Byte.SIZE;
        int partialBits = materializedRows - fullBytes * Byte.SIZE;
        for (int i = 0; i < byteCount; i++) {
          int nullBits;
          if (i < fullBytes) {
            nullBits = bitMapBytes == null ? 0 : bitMapBytes[i] & 0xFF;
          } else if (i == fullBytes) {
            // Rows from materializedRows on are implicit nulls, so their bits stay set.
            int materializedMask = partialBits == 0 ? 0 : (1 << partialBits) - 1;
            int bitmapBits = bitMapBytes == null ? 0 : bitMapBytes[i] & 0xFF;
            nullBits = (bitmapBits & materializedMask) | (~materializedMask & 0xFF);
          } else {
            nullBits = 0xFF;
          }
          rowBitsArr[byteIndex + i] &= (byte) nullBits;
        }
      }
    }
    return new BitMap(rowCount, rowBitsArr);
  }

  public int getAvgPointSizeOfLargestColumn() {
    int largestPrimitivePointSize = 8; // TimeColumn or int64,double ValueColumn
    long largestBinaryChunkSize = 0;
    int largestBinaryColumnIndex = 0;
    for (int i = 0; i < memoryBinaryChunkSize.length; i++) {
      if (memoryBinaryChunkSize[i] > largestBinaryChunkSize) {
        largestBinaryChunkSize = memoryBinaryChunkSize[i];
        largestBinaryColumnIndex = i;
      }
    }
    if (largestBinaryChunkSize == 0) {
      return largestPrimitivePointSize;
    }
    int columnValueCnt = getColumnValueCnt(largestBinaryColumnIndex);
    if (columnValueCnt == 0) {
      return largestPrimitivePointSize;
    }
    long avgPointSizeOfLargestBinaryColumn = largestBinaryChunkSize / columnValueCnt;
    return (int) Math.max(avgPointSizeOfLargestBinaryColumn, largestPrimitivePointSize);
  }

  private int getColumnValueCnt(int columnIndex) {
    int pointNum = 0;
    for (int i = 0; i < rowCount; i++) {
      if (!isNullValue(i, columnIndex)) {
        pointNum++;
      }
    }
    return pointNum;
  }

  public List<List<BitMap>> getBitMaps() {
    return bitMaps;
  }

  public boolean isAllDeleted() {
    return timeDeletedCnt == rowCount;
  }

  public AlignedTVListIterator iterator(
      Ordering scanOrder,
      int rowCount,
      Filter globalTimeFilter,
      List<TSDataType> dataTypeList,
      List<Integer> columnIndexList,
      List<TimeRange> timeColumnDeletion,
      List<List<TimeRange>> valueColumnsDeletionList,
      Integer floatPrecision,
      List<TSEncoding> encodingList,
      boolean ignoreAllNullRows,
      int maxNumberOfPointsInPage,
      QueryContext queryContext) {
    return new AlignedTVListIterator(
        scanOrder,
        rowCount,
        globalTimeFilter,
        dataTypeList,
        columnIndexList,
        timeColumnDeletion,
        valueColumnsDeletionList,
        floatPrecision,
        encodingList,
        ignoreAllNullRows,
        maxNumberOfPointsInPage,
        queryContext);
  }

  /* AlignedTVList Iterator */
  public class AlignedTVListIterator extends TVListIterator implements AlignedPointReader {
    private final BitMap allValueColDeletedMap;
    private final List<TSDataType> dataTypeList;
    private final List<Integer> columnIndexList;
    private final List<TimeRange> timeColumnDeletion;
    private final List<List<TimeRange>> valueColumnsDeletionList;
    private final int floatPrecision;
    private final List<TSEncoding> encodingList;
    private final boolean ignoreAllNullRows;
    private final List<TypeServices.AlignedTVListChunkWriter> chunkValueWriters;

    // remember the selected index of last not-null value for each column during prepareNext phase
    private final int[] selectedIndices;
    private boolean findValidRow;
    private boolean lastRowComplete = false;

    private final int[] timeDeleteCursor = {0};
    private final List<int[]> valueColumnDeleteCursor = new ArrayList<>();

    public AlignedTVListIterator(
        Ordering scanOrder,
        int rowCount,
        Filter globalTimeFilter,
        List<TSDataType> dataTypeList,
        List<Integer> columnIndexList,
        List<TimeRange> timeColumnDeletion,
        List<List<TimeRange>> valueColumnsDeletionList,
        Integer floatPrecision,
        List<TSEncoding> encodingList,
        boolean ignoreAllNullRows,
        int maxNumberOfPointsInPage,
        QueryContext queryContext) {
      super(
          scanOrder,
          rowCount,
          globalTimeFilter,
          null,
          null,
          null,
          maxNumberOfPointsInPage,
          queryContext);
      this.dataTypeList = dataTypeList;
      this.columnIndexList =
          (columnIndexList == null)
              ? IntStream.range(0, dataTypes.size()).boxed().collect(Collectors.toList())
              : columnIndexList;
      this.allValueColDeletedMap = ignoreAllNullRows ? getAllValueColDeletedMap(this.rows) : null;
      this.floatPrecision = floatPrecision != null ? floatPrecision : 0;
      this.encodingList = encodingList;
      this.timeColumnDeletion = timeColumnDeletion;
      this.valueColumnsDeletionList = valueColumnsDeletionList;
      this.ignoreAllNullRows = ignoreAllNullRows;
      this.chunkValueWriters =
          dataTypeList.stream()
              .map(
                  dataType ->
                      TypeServices.StorageEngine.ALIGNED_TV_LIST_CHUNK_WRITER_SERVICE.call(
                          Type.fromTsDataType(dataType)))
              .collect(Collectors.toList());
      this.selectedIndices = new int[dataTypeList.size()];
      timeDeleteCursor[0] =
          (timeColumnDeletion == null || scanOrder.isAscending())
              ? 0
              : (timeColumnDeletion.size() - 1);
      for (int i = 0; i < dataTypeList.size(); i++) {
        List<TimeRange> valueColumnDeletions =
            valueColumnsDeletionList == null ? null : valueColumnsDeletionList.get(i);
        int cursor =
            (valueColumnDeletions == null || scanOrder.isAscending())
                ? 0
                : (valueColumnDeletions.size() - 1);
        valueColumnDeleteCursor.add(new int[] {cursor});
      }
    }

    @Override
    @SuppressWarnings("java:S6541")
    protected void prepareNext() {
      // find the first row that is neither deleted nor empty (all NULL values)
      findValidRow = false;
      long filteredRows = 0;
      boolean isRecord = this.getQueryContext() != null && this.getQueryContext().isVerbose();

      while (index < rows && !findValidRow) {
        // all columns values are deleted
        int convertedScanOrderValueIndex = getValueIndex(getScanOrderIndex(index));
        if ((allValueColDeletedMap != null
                && allValueColDeletedMap.isMarked(convertedScanOrderValueIndex))
            || isTimeDeleted(convertedScanOrderValueIndex, false)) {
          index++;
          continue;
        }
        long time = getTime(getScanOrderIndex(index));
        if (isPointDeleted(time, timeColumnDeletion, timeDeleteCursor, scanOrder)) {
          index++;
          continue;
        }
        if (!isTimeSatisfied(time)) {
          index++;
          filteredRows++;
          continue;
        }

        // does not find any valid row
        if (index >= rows) {
          probeNext = true;
          if (isRecord) {
            this.getQueryContext().getQueryStatistics().addFilteredRowsOfRowLevel(filteredRows);
          }
          return;
        }
        // When traversing in ASC order, we only need to overwrite the previous non-null value
        // with the non-null value encountered later.
        // When traversing in DESC order, we need to keep the non-null value encountered first,
        // and only overwrite it if the previous value is null and current value is non-null.
        for (int i = 0; i < selectedIndices.length; i++) {
          // In order to identify the previous null, we use index -1 here to represent.
          // The -1 here is also used for checking all null rows
          selectedIndices[i] = isNullValue(index, i) ? -1 : index;
        }
        findValidRow = true;

        // handle duplicated timestamp
        // We can use the selectedIndices structure to handle the value coverage of ASC or DESC
        // traversal
        while (index + 1 < rows
            && getTime(getScanOrderIndex(index + 1)) == getTime(getScanOrderIndex(index))) {
          index++;
          // skip all-Null rows if allValueColDeletedMap exists
          if (allValueColDeletedMap == null
              || !allValueColDeletedMap.isMarked(getValueIndex(getScanOrderIndex(index)))) {
            for (int columnIndex = 0; columnIndex < dataTypeList.size(); columnIndex++) {
              if (!scanOrder.isAscending() && selectedIndices[columnIndex] != -1) {
                // non -1 value means it already set the latest point index
                continue;
              }
              // update selected index if the column is not null
              if (!isNullValue(index, columnIndex)) {
                selectedIndices[columnIndex] = index;
              }
            }
          }
        }

        // valueColumnsDeletionList is set when AlignedTVList iterator is created by
        // MemPointIterator.single method. Otherwise, it is checked by
        // MergeSortMultiAlignedTVListIterator or OrderedMultiAlignedTVListIterator.
        if (ignoreAllNullRows) {
          BitMap bitMap = null;
          time = getTime(getScanOrderIndex(index));
          for (int columnIndex = 0; columnIndex < dataTypeList.size(); columnIndex++) {
            if (selectedIndices[columnIndex] == -1
                || (valueColumnsDeletionList != null
                    && isPointDeleted(
                        time,
                        valueColumnsDeletionList.get(columnIndex),
                        valueColumnDeleteCursor.get(columnIndex),
                        scanOrder))) {
              bitMap =
                  bitMap == null ? BitMap.createBitMapDynamically(dataTypeList.size()) : bitMap;
              bitMap.mark(columnIndex);
            }
          }
          if (bitMap != null && bitMap.isAllMarked()) {
            findValidRow = false;
            index++;
            continue;
          }
        }
        // We previously set some -1. If these values are still -1 in the end,
        // it means that each index is invalid. At this time, we can use any one at random.
        for (int i = 0; i < selectedIndices.length; i++) {
          if (selectedIndices[i] == -1) {
            selectedIndices[i] = index;
          }
        }
      }
      probeNext = true;
      if (isRecord) {
        this.getQueryContext().getQueryStatistics().addFilteredRowsOfRowLevel(filteredRows);
      }
    }

    // When used as a point reader, we should not apply a pagination controller or push down filter
    // because it has not yet been merged with other data.
    @Override
    public TimeValuePair nextTimeValuePair() {
      if (!hasNextTimeValuePair()) {
        lastRowComplete = false;
        return null;
      }
      TsPrimitiveType[] vector = new TsPrimitiveType[dataTypeList.size()];
      boolean complete = true;
      for (int columnIndex = 0; columnIndex < dataTypeList.size(); columnIndex++) {
        TsPrimitiveType val = getPrimitiveTypeObject(selectedIndices[columnIndex], columnIndex);
        vector[columnIndex] = val;
        if (complete
            && (val == null
                || (val instanceof TsPrimitiveType.TsBinary && val.getBinary() == null))) {
          complete = false;
        }
      }
      TimeValuePair tvPair =
          new TimeValuePair(
              getTime(getScanOrderIndex(index)),
              Type.fromTsDataType(TSDataType.VECTOR).getTsPrimitiveType(vector));

      lastRowComplete = complete;
      next();
      return tvPair;
    }

    @Override
    public boolean isLastRowComplete() {
      return lastRowComplete;
    }

    @Override
    public TimeValuePair currentTimeValuePair() {
      if (!hasCurrent()) {
        return null;
      }
      TsPrimitiveType[] vector = new TsPrimitiveType[dataTypeList.size()];
      for (int columnIndex = 0; columnIndex < dataTypeList.size(); columnIndex++) {
        vector[columnIndex] = getPrimitiveTypeObject(selectedIndices[columnIndex], columnIndex);
      }
      return new TimeValuePair(
          getTime(getScanOrderIndex(index)),
          Type.fromTsDataType(TSDataType.VECTOR).getTsPrimitiveType(vector));
    }

    public TsPrimitiveType getPrimitiveTypeObject(int rowIndex, int columnIndex) {
      rowIndex = getScanOrderIndex(rowIndex);
      int valueIndex = getValueIndex(rowIndex);
      if (valueIndex < 0 || valueIndex >= rows) {
        return null;
      }
      int validColumnIndex = columnIndexList.get(columnIndex);
      if (validColumnIndex < 0 || validColumnIndex >= dataTypes.size()) {
        return null;
      }
      if (outer.isNullValue(valueIndex, validColumnIndex)) {
        return null;
      }
      TSDataType sourceDataType = dataTypes.get(validColumnIndex);
      TSDataType targetDataType = dataTypeList.get(columnIndex);
      Type resultType =
          targetDataType == TSDataType.DATE
              ? Type.fromTsDataType(targetDataType)
              : getPhysicalType(targetDataType);
      return getPrimitiveTypeByValueIndex(
          valueIndex,
          validColumnIndex,
          resultType,
          sourceDataType,
          targetDataType,
          floatPrecision,
          encodingList == null ? null : encodingList.get(columnIndex));
    }

    @Override
    @SuppressWarnings("java:S6541")
    public boolean hasNextBatch() {
      if (!paginationController.hasCurLimit()) {
        return false;
      }
      if (!probeNext) {
        prepareNext();
      }
      if (findValidRow && selectedIndices.length > 0) {
        index = Arrays.stream(selectedIndices).min().getAsInt();
      }
      return index < rows && !isCurrentTimeExceedTimeRange(getTime(getScanOrderIndex(index)));
    }

    private boolean isRowInvalid(
        int rowIndex, long time, int[] deleteCursor, long[] filteredRowsByTimeFilter) {
      if ((allValueColDeletedMap != null
              && allValueColDeletedMap.isMarked(getValueIndex(getScanOrderIndex(rowIndex))))
          || isTimeDeleted(getScanOrderIndex(rowIndex))
          || isPointDeleted(time, timeColumnDeletion, deleteCursor, scanOrder)) {
        return true;
      }

      // only count the filtered rows when data is filtered only by Time filter
      if (!isTimeSatisfied(time)) {
        if (filteredRowsByTimeFilter != null) {
          filteredRowsByTimeFilter[0]++;
        }
        return true;
      }
      return false;
    }

    private LazyBitMap markRowAsInvalid(
        LazyBitMap timeInvalidInfo, int rowIndex, int maxRowCountOfCurrentBatch) {
      if (timeInvalidInfo == null) {
        timeInvalidInfo = new LazyBitMap(rowIndex, maxRowCountOfCurrentBatch, rows - 1);
      }
      timeInvalidInfo.mark(rowIndex);
      return timeInvalidInfo;
    }

    @Override
    public TsBlock nextBatch() {
      int maxRowCountOfCurrentBatch = Math.min(rows - index, maxNumberOfPointsInPage);
      TsBlockBuilder builder = new TsBlockBuilder(maxRowCountOfCurrentBatch, dataTypeList);
      // Time column
      TimeColumnBuilder timeBuilder = builder.getTimeColumnBuilder();

      int validRowCount = 0;
      // Rows that are deleted or whose timestamps do not match the filter are considered invalid.
      // The corresponding bit is set to true if the row is not needed.
      LazyBitMap timeInvalidInfo = null;
      LazyBitMap timeDuplicatedInfo = null;

      int[] deleteCursor = {0};
      int startIndex = index;

      boolean isVerbose = this.getQueryContext().isVerbose();
      long[] filteredRowsByTimeFilter = this.getQueryContext().isVerbose() ? new long[] {0} : null;

      // time column
      for (; index < rows; index++) {
        long time = getTime(getScanOrderIndex(index));
        if (validRowCount >= maxNumberOfPointsInPage || isCurrentTimeExceedTimeRange(time)) {
          break;
        }
        // skip invalid row
        if (isRowInvalid(index, time, deleteCursor, filteredRowsByTimeFilter)) {
          timeInvalidInfo = markRowAsInvalid(timeInvalidInfo, index, maxRowCountOfCurrentBatch);
          continue;
        }
        int nextRowIndex = index + 1;
        while (nextRowIndex < rows
            && (isRowInvalid(
                nextRowIndex,
                getTime(getScanOrderIndex(nextRowIndex)),
                deleteCursor,
                filteredRowsByTimeFilter))) {
          timeInvalidInfo =
              markRowAsInvalid(timeInvalidInfo, nextRowIndex, maxRowCountOfCurrentBatch);
          nextRowIndex++;
        }
        if ((nextRowIndex == rows || time != getTime(getScanOrderIndex(nextRowIndex)))) {
          timeBuilder.writeLong(time);
          validRowCount++;
        } else {
          if (Objects.isNull(timeDuplicatedInfo)) {
            timeDuplicatedInfo = new LazyBitMap(index, maxRowCountOfCurrentBatch, rows - 1);
          }
          // For this timeDuplicatedInfo, we mark all positions that are not the last one in the
          // ASC traversal. It has the same behaviour for the DESC traversal, because our ultimate
          // goal is to process all the data with the same timestamp before writing it into TsBlock.
          timeDuplicatedInfo.mark(index);
        }
        index = nextRowIndex - 1;
      }
      // record the filtered rows by time filter
      if (isVerbose && filteredRowsByTimeFilter != null && filteredRowsByTimeFilter[0] > 0) {
        this.getQueryContext()
            .getQueryStatistics()
            .addFilteredRowsOfRowLevel(filteredRowsByTimeFilter[0]);
      }

      boolean[] hasAnyNonNullValue = new boolean[validRowCount];
      int columnCount = dataTypeList.size();
      int currentWriteRowIndex;
      // value columns
      for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
        int validColumnIndex = columnIndexList.get(columnIndex);

        deleteCursor = new int[] {0};
        // Pair of Time and Index
        Pair<Long, Integer> lastValidPointIndexForTimeDupCheck = null;
        if (Objects.nonNull(timeDuplicatedInfo)) {
          lastValidPointIndexForTimeDupCheck = new Pair<>(Long.MIN_VALUE, null);
        }
        ColumnBuilder valueBuilder = builder.getColumnBuilder(columnIndex);
        TypeServices.ArrayValueColumnWriter valueWriter =
            validColumnIndex < 0 || validColumnIndex >= dataTypes.size()
                ? null
                : TypeServices.StorageEngine.ARRAY_VALUE_COLUMN_WRITER_SERVICE.call(
                    Type.fromTsDataType(dataTypes.get(validColumnIndex)));
        currentWriteRowIndex = 0;
        for (int sortedRowIndex = startIndex; sortedRowIndex < index; sortedRowIndex++) {
          // skip invalid rows
          if (Objects.nonNull(timeInvalidInfo)) {
            if (timeInvalidInfo.isMarked(sortedRowIndex)) {
              continue;
            }
          }
          // skip time duplicated rows
          if (Objects.nonNull(timeDuplicatedInfo)) {
            if (!outer.isNullValue(
                getValueIndex(getScanOrderIndex(sortedRowIndex)), validColumnIndex)) {
              lastValidPointIndexForTimeDupCheck.left = getTime(getScanOrderIndex(sortedRowIndex));
              if (scanOrder.isAscending()) {
                lastValidPointIndexForTimeDupCheck.right =
                    getValueIndex(getScanOrderIndex(sortedRowIndex));
              } else if (lastValidPointIndexForTimeDupCheck.right == null) {
                // For DESC traversal, we need to keep the first non-null value encountered
                // We can use lastValidPointIndexForTimeDupCheck.right as a judgment method to see
                // if it is null
                lastValidPointIndexForTimeDupCheck.right =
                    getValueIndex(getScanOrderIndex(sortedRowIndex));
              }
            }
            // timeDuplicatedInfo was constructed when traversing the time column before. It can be
            // reused when traversing each value column to skip non-last rows with
            // duplicated timestamps.
            // Until the last duplicate timestamp is encountered, it will be skipped here.
            if (timeDuplicatedInfo.isMarked(sortedRowIndex)) {
              continue;
            }
          }

          // append null value when query column does not exist in current aligned TVList
          if (validColumnIndex < 0 || validColumnIndex >= dataTypes.size()) {
            valueBuilder.appendNull();
            currentWriteRowIndex++;
            continue;
          }

          // The part of code solves the following problem:
          // Time: 1,2,2,3
          // Value: 1,2,null,null
          // When rowIndex:1, pair(min,null), timeDuplicateInfo:false, write(T:1,V:1)
          // When rowIndex:2, pair(2,2), timeDuplicateInfo:true, skip writing value
          // When rowIndex:3, pair(2,2), timeDuplicateInfo:false, T:2==pair.left:2, write(T:2,V:2)
          // When rowIndex:4, pair(2,2), timeDuplicateInfo:false, T:3!=pair.left:2,
          // write(T:3,V:null)
          int originRowIndex;
          if (Objects.nonNull(lastValidPointIndexForTimeDupCheck)
              && (getTime(getScanOrderIndex(sortedRowIndex))
                  == lastValidPointIndexForTimeDupCheck.left)
              && Objects.nonNull(lastValidPointIndexForTimeDupCheck.right)) {
            originRowIndex = lastValidPointIndexForTimeDupCheck.right;
            // For DESC traversal, the judgment of whether the previous point is null depends on
            // lastValidPointIndexForTimeDupCheck.right, so we need to remember to clean it up
            // after writing a point
            lastValidPointIndexForTimeDupCheck.right = null;
          } else {
            originRowIndex = getValueIndex(getScanOrderIndex(sortedRowIndex));
          }
          if (outer.isNullValue(originRowIndex, validColumnIndex)
              || isPointDeleted(
                  getTime(getScanOrderIndex(sortedRowIndex)),
                  Objects.isNull(valueColumnsDeletionList)
                      ? null
                      : valueColumnsDeletionList.get(columnIndex),
                  deleteCursor,
                  scanOrder)) {
            valueBuilder.appendNull();
            currentWriteRowIndex++;
            continue;
          }
          hasAnyNonNullValue[currentWriteRowIndex++] = true;
          writeToColumn(validColumnIndex, valueBuilder, originRowIndex, columnIndex, valueWriter);
        }
      }
      builder.declarePositions(validRowCount);
      TsBlock tsBlock = builder.build();
      if (ignoreAllNullRows && needRebuildTsBlock(hasAnyNonNullValue)) {
        // if exist all null rows, at most have validRowCount - 1 valid rows
        // When rebuilding TsBlock, pushDownFilter and paginationController are also processed.
        tsBlock =
            reBuildTsBlock(hasAnyNonNullValue, validRowCount, dataTypeList, tsBlock, isVerbose);
      } else if (pushDownFilter != null) {
        TsBlockBuilder tsBlockBuilder =
            new TsBlockBuilder(
                Math.min(maxNumberOfPointsInPage, tsBlock.getPositionCount()), dataTypeList);

        // record the filtered rows if verbose is specified
        tsBlock =
            isVerbose
                ? TsBlockUtil.applyFilterAndLimitOffsetToTsBlock(
                    tsBlock,
                    tsBlockBuilder,
                    pushDownFilter,
                    paginationController,
                    s -> this.getQueryContext().getQueryStatistics().addFilteredRowsOfRowLevel(s))
                : TsBlockUtil.applyFilterAndLimitOffsetToTsBlock(
                    tsBlock, tsBlockBuilder, pushDownFilter, paginationController);

      } else {
        tsBlock = paginationController.applyTsBlock(tsBlock);
      }
      addTsBlock(tsBlock);

      probeNext = false;
      return tsBlock;
    }

    private void writeToColumn(
        int validColumnIndex,
        ColumnBuilder valueBuilder,
        int originRowIndex,
        int columnIndex,
        TypeServices.ArrayValueColumnWriter valueWriter) {
      int arrayIndex = originRowIndex / ARRAY_SIZE;
      int elementIndex = originRowIndex % ARRAY_SIZE;
      TSDataType sourceDataType = dataTypes.get(validColumnIndex);
      TSDataType targetDataType = dataTypeList.get(columnIndex);
      TSEncoding encoding = encodingList == null ? null : encodingList.get(columnIndex);
      if (sourceDataType == targetDataType) {
        valueWriter.write(
            valueBuilder,
            values.get(validColumnIndex).get(arrayIndex),
            elementIndex,
            floatPrecision,
            encoding);
        return;
      }

      Type resultType =
          targetDataType == TSDataType.DATE
              ? Type.fromTsDataType(targetDataType)
              : getPhysicalType(targetDataType);
      TsPrimitiveType value =
          getPrimitiveTypeByValueIndex(
              originRowIndex,
              validColumnIndex,
              resultType,
              sourceDataType,
              targetDataType,
              floatPrecision,
              encoding);
      Type.fromTsDataType(targetDataType).write(valueBuilder, value);
    }

    private TsBlock reBuildTsBlock(
        boolean[] hasAnyNonNullValue,
        int previousValidRowCount,
        List<TSDataType> tsDataTypeList,
        TsBlock previousTsBlock,
        boolean isVerbose) {
      boolean[] selection = hasAnyNonNullValue;
      if (pushDownFilter != null) {
        // record the filtered rows if verbose is specified
        selection =
            isVerbose
                ? pushDownFilter.satisfyTsBlock(
                    hasAnyNonNullValue,
                    previousTsBlock,
                    s -> this.getQueryContext().getQueryStatistics().addFilteredRowsOfRowLevel(s))
                : pushDownFilter.satisfyTsBlock(hasAnyNonNullValue, previousTsBlock);
      }
      TsBlockBuilder builder = new TsBlockBuilder(previousValidRowCount - 1, tsDataTypeList);
      TimeColumnBuilder timeColumnBuilder = builder.getTimeColumnBuilder();
      Column timeColumn = previousTsBlock.getTimeColumn();
      int stopIndex = previousValidRowCount;
      for (int i = 0; i < previousValidRowCount; i++) {
        if (selection[i]) {
          if (paginationController.hasCurOffset()) {
            paginationController.consumeOffset();
            selection[i] = false;
          } else if (paginationController.hasCurLimit()) {
            timeColumnBuilder.writeLong(timeColumn.getLong(i));
            builder.declarePosition();
            paginationController.consumeLimit();
          } else {
            stopIndex = i;
            break;
          }
        }
      }

      for (int columnIndex = 0; columnIndex < tsDataTypeList.size(); columnIndex++) {
        ColumnBuilder columnBuilder = builder.getColumnBuilder(columnIndex);
        Column column = previousTsBlock.getColumn(columnIndex);
        for (int i = 0; i < stopIndex; i++) {
          if (selection[i]) {
            if (column.isNull(i)) {
              columnBuilder.appendNull();
            } else {
              columnBuilder.write(column, i);
            }
          }
        }
      }
      return builder.build();
    }

    @Override
    @SuppressWarnings("java:S6541")
    public void encodeBatch(IChunkWriter chunkWriter, BatchEncodeInfo encodeInfo, long[] times) {
      int maxRowCountOfCurrentBatch =
          Math.min(
              rows - index,
              Math.min(
                  (int) encodeInfo.maxNumberOfPointsInChunk - encodeInfo.pointNumInChunk, // NOSONAR
                  encodeInfo.maxNumberOfPointsInPage - encodeInfo.pointNumInPage));
      AlignedChunkWriterImpl alignedChunkWriter = (AlignedChunkWriterImpl) chunkWriter;

      // duplicated time or deleted time are all invalid, true if we don't need this row
      LazyBitMap timeDuplicateInfo = null;

      int startIndex = index;
      // time column
      for (; index < rows; index++) {
        if (encodeInfo.pointNumInChunk >= encodeInfo.maxNumberOfPointsInChunk
            || encodeInfo.pointNumInPage >= encodeInfo.maxNumberOfPointsInPage) {
          break;
        }
        // skip empty row
        if (allValueColDeletedMap != null && allValueColDeletedMap.isMarked(getValueIndex(index))) {
          continue;
        }
        if (isTimeDeleted(index)) {
          continue;
        }
        int nextRowIndex = index + 1;
        while (nextRowIndex < rows
            && ((allValueColDeletedMap != null
                    && allValueColDeletedMap.isMarked(getValueIndex(nextRowIndex)))
                || (isTimeDeleted(nextRowIndex)))) {
          nextRowIndex++;
        }
        long time = getTime(index);
        if (nextRowIndex == rows || time != getTime(nextRowIndex)) {
          times[encodeInfo.pointNumInPage++] = time;
          encodeInfo.pointNumInChunk++;
        } else {
          if (Objects.isNull(timeDuplicateInfo)) {
            timeDuplicateInfo = new LazyBitMap(index, maxRowCountOfCurrentBatch, rows - 1);
          }
          timeDuplicateInfo.mark(index);
        }
        index = nextRowIndex - 1;
      }

      int columnCount = dataTypeList.size();
      // value columns
      for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
        ValueChunkWriter valueChunkWriter =
            alignedChunkWriter.getValueChunkWriterByIndex(columnIndex);
        int validColumnIndex = columnIndexList.get(columnIndex);

        // Pair of Time and Index
        Pair<Long, Integer> lastValidPointIndexForTimeDupCheck = null;
        if (Objects.nonNull(timeDuplicateInfo)) {
          lastValidPointIndexForTimeDupCheck = new Pair<>(Long.MIN_VALUE, null);
        }
        for (int sortedRowIndex = startIndex; sortedRowIndex < index; sortedRowIndex++) {
          // skip empty row
          if ((allValueColDeletedMap != null
                  && allValueColDeletedMap.isMarked(getValueIndex(sortedRowIndex)))
              || (isTimeDeleted(sortedRowIndex))) {
            continue;
          }
          long time = getTime(sortedRowIndex);
          // skip time duplicated or totally deleted rows
          if (Objects.nonNull(timeDuplicateInfo)) {
            if (!outer.isNullValue(getValueIndex(sortedRowIndex), validColumnIndex)) {
              lastValidPointIndexForTimeDupCheck.left = getTime(sortedRowIndex);
              lastValidPointIndexForTimeDupCheck.right = getValueIndex(sortedRowIndex);
            }
            if (timeDuplicateInfo.isMarked(sortedRowIndex)) {
              continue;
            }
          }

          // The part of code solves the following problem:
          // Time: 1,2,2,3
          // Value: 1,2,null,null
          // When rowIndex:1, pair(min,null), timeDuplicateInfo:false, write(T:1,V:1)
          // When rowIndex:2, pair(2,2), timeDuplicateInfo:true, skip writing value
          // When rowIndex:3, pair(2,2), timeDuplicateInfo:false, T:2==pair.left:2, write(T:2,V:2)
          // When rowIndex:4, pair(2,2), timeDuplicateInfo:false, T:3!=pair.left:2,
          // write(T:3,V:null)
          int originRowIndex;
          if (Objects.nonNull(lastValidPointIndexForTimeDupCheck)
              && (getTime(sortedRowIndex) == lastValidPointIndexForTimeDupCheck.left)) {
            originRowIndex = lastValidPointIndexForTimeDupCheck.right;
          } else {
            originRowIndex = getValueIndex(sortedRowIndex);
          }

          boolean isNull = outer.isNullValue(originRowIndex, validColumnIndex);
          chunkValueWriters
              .get(columnIndex)
              .write(valueChunkWriter, time, outer, originRowIndex, validColumnIndex, isNull);
        }
      }
      probeNext = false;
    }

    public int[] getSelectedIndices() {
      return selectedIndices;
    }

    public int getSelectedIndex(int column) {
      return selectedIndices[column];
    }

    public AlignedTVList getAlignedTVList() {
      return outer;
    }

    /**
     * @param rowIndex index of sorted rows in the Aligned TVList.
     * @param columnIndex index of columnIndexList for the query.
     * @return boolean
     */
    public boolean isNullValue(int rowIndex, int columnIndex) {
      // valueIndex is converted index of values
      int valueIndex = getValueIndex(getScanOrderIndex(rowIndex));
      // validColumnIndex is converted index of columns in the Aligned TVList.
      int validColumnIndex = columnIndexList.get(columnIndex);
      if (validColumnIndex < 0 || validColumnIndex >= dataTypes.size()) {
        return true;
      }
      return outer.isNullValue(valueIndex, validColumnIndex);
    }
  }
}
