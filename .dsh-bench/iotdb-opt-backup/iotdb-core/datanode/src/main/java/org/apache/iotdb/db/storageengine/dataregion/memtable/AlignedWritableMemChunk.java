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

package org.apache.iotdb.db.storageengine.dataregion.memtable;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.storageengine.dataregion.flush.ChunkWriterPool;
import org.apache.iotdb.db.storageengine.dataregion.flush.PooledChunkWriterTask;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALWriteUtils;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.db.utils.datastructure.BatchEncodeInfo;
import org.apache.iotdb.db.utils.datastructure.MemPointIterator;
import org.apache.iotdb.db.utils.datastructure.MemPointIteratorFactory;
import org.apache.iotdb.db.utils.datastructure.TVList;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.ARRAY_SIZE;
import static org.apache.iotdb.db.utils.ModificationUtils.isPointDeleted;

public class AlignedWritableMemChunk extends AbstractWritableMemChunk {

  private Map<String, Integer> measurementIndexMap;
  private List<TSDataType> dataTypes;
  private final List<IMeasurementSchema> schemaList;
  // Note: Use AbstractWritableMemChunk.workingListForFlush instead of list in FlushTask
  private AlignedTVList list;
  private List<AlignedTVList> sortedList;
  private long sortedRowCount = 0;

  private static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();
  private final int TVLIST_SORT_THRESHOLD = CONFIG.getTvListSortThreshold();

  private static final String UNSUPPORTED_TYPE = DataNodeMiscMessages.UNSUPPORTED_DATA_TYPE;

  private EncryptParameter encryptParameter;

  public AlignedWritableMemChunk(List<IMeasurementSchema> schemaList) {
    this(schemaList, EncryptUtils.getEncryptParameter());
  }

  public AlignedWritableMemChunk(
      List<IMeasurementSchema> schemaList, EncryptParameter encryptParameter) {
    this.measurementIndexMap = new LinkedHashMap<>();
    this.dataTypes = new ArrayList<>();
    this.schemaList = schemaList;
    for (int i = 0; i < schemaList.size(); i++) {
      measurementIndexMap.put(schemaList.get(i).getMeasurementName(), i);
      dataTypes.add(schemaList.get(i).getType());
    }
    this.list = AlignedTVList.newAlignedList(dataTypes);
    this.sortedList = new ArrayList<>();
    this.encryptParameter = encryptParameter;
  }

  private AlignedWritableMemChunk(List<IMeasurementSchema> schemaList, AlignedTVList list) {
    this(schemaList, list, EncryptUtils.getEncryptParameter());
  }

  private AlignedWritableMemChunk(
      List<IMeasurementSchema> schemaList, AlignedTVList list, EncryptParameter encryptParameter) {
    this.measurementIndexMap = new LinkedHashMap<>();
    this.schemaList = schemaList;
    for (int i = 0; i < schemaList.size(); i++) {
      measurementIndexMap.put(schemaList.get(i).getMeasurementName(), i);
    }
    this.list = list;
    this.dataTypes = list.getTsDataTypes();
    this.sortedList = new ArrayList<>();
    this.encryptParameter = encryptParameter;
  }

  public Set<String> getAllMeasurements() {
    return measurementIndexMap.keySet();
  }

  public boolean containsMeasurement(String measurementId) {
    return measurementIndexMap.containsKey(measurementId);
  }

  int getMeasurementIndex(String measurementId) {
    return measurementIndexMap.get(measurementId);
  }

  @Override
  public void putLong(long t, long v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putInt(long t, int v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putFloat(long t, float v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putDouble(long t, double v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putBinary(long t, Binary v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putBoolean(long t, boolean v) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putAlignedRow(long t, Object[] v) {
    list.putAlignedValue(t, v);
  }

  @Override
  public void putLongs(long[] t, long[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putInts(long[] t, int[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putFloats(long[] t, float[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putDoubles(long[] t, double[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putBinaries(long[] t, Binary[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putBooleans(long[] t, boolean[] v, BitMap bitMap, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void putAlignedTablet(
      long[] t, Object[] v, BitMap[] bitMaps, int start, int end, TSStatus[] results) {
    list.putAlignedValues(t, v, bitMaps, start, end, results);
  }

  @Override
  public void writeNonAlignedPoint(long insertTime, Object objectValue) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  @Override
  public void writeNonAlignedTablet(
      long[] times, Object valueList, BitMap bitMap, TSDataType dataType, int start, int end) {
    throw new UnSupportedDataTypeException(UNSUPPORTED_TYPE + TSDataType.VECTOR);
  }

  protected void handoverAlignedTvList() {
    if (!list.isSorted()) {
      list.sort();
    }
    sortedList.add(list);
    this.sortedRowCount += list.rowCount();
    this.list = AlignedTVList.newAlignedList(new ArrayList<>(dataTypes));
    this.dataTypes = list.getTsDataTypes();
  }

  @Override
  public void writeAlignedPoints(
      long insertTime, Object[] objectValue, List<IMeasurementSchema> schemaList) {
    Object[] reorderedValue =
        checkAndReorderColumnValuesInInsertPlan(schemaList, objectValue, null).left;
    putAlignedRow(insertTime, reorderedValue);
    if (TVLIST_SORT_THRESHOLD > 0 && list.rowCount() >= TVLIST_SORT_THRESHOLD) {
      handoverAlignedTvList();
    }
  }

  @Override
  public void writeAlignedTablet(
      long[] times,
      Object[] valueList,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results) {
    Pair<Object[], BitMap[]> pair =
        checkAndReorderColumnValuesInInsertPlan(schemaList, valueList, bitMaps);
    Object[] reorderedColumnValues = pair.left;
    BitMap[] reorderedBitMaps = pair.right;
    putAlignedTablet(times, reorderedColumnValues, reorderedBitMaps, start, end, results);
    if (TVLIST_SORT_THRESHOLD > 0 && list.rowCount() >= TVLIST_SORT_THRESHOLD) {
      handoverAlignedTvList();
    }
  }

  /**
   * Register missing measurements in insertion order, then reorder values and bitmaps into the
   * memchunk's column order.
   *
   * @param schemaListInInsertPlan Contains all existed schema in InsertPlan. If some timeseries
   *     have been deleted, there will be null in its slot.
   * @return values and bitmaps aligned with this memchunk's schema list
   */
  private Pair<Object[], BitMap[]> checkAndReorderColumnValuesInInsertPlan(
      List<IMeasurementSchema> schemaListInInsertPlan, Object[] columnValues, BitMap[] bitMaps) {
    Object[] reorderedColumnValues = new Object[schemaList.size()];
    BitMap[] reorderedBitMaps = bitMaps == null ? null : new BitMap[schemaList.size()];
    for (int i = 0; i < schemaListInInsertPlan.size(); i++) {
      IMeasurementSchema measurementSchema = schemaListInInsertPlan.get(i);
      if (measurementSchema != null) {
        Integer index = measurementIndexMap.get(measurementSchema.getMeasurementName());
        if (index == null) {
          // Keep writes without new measurements on a single-pass path. Only the first missing
          // measurement triggers a batch extension and one resize of the reordered arrays.
          extendColumnsInInsertPlan(schemaListInInsertPlan, i);
          reorderedColumnValues = Arrays.copyOf(reorderedColumnValues, schemaList.size());
          if (reorderedBitMaps != null) {
            reorderedBitMaps = Arrays.copyOf(reorderedBitMaps, schemaList.size());
          }
          index = measurementIndexMap.get(measurementSchema.getMeasurementName());
        }
        reorderedColumnValues[index] = columnValues[i];
        if (bitMaps != null) {
          reorderedBitMaps[index] = bitMaps[i];
        }
      }
    }
    return new Pair<>(reorderedColumnValues, reorderedBitMaps);
  }

  private void extendColumnsInInsertPlan(
      List<IMeasurementSchema> schemaListInInsertPlan, int startIndex) {
    List<TSDataType> newDataTypes = new ArrayList<>();
    for (int i = startIndex; i < schemaListInInsertPlan.size(); i++) {
      IMeasurementSchema measurementSchema = schemaListInInsertPlan.get(i);
      if (measurementSchema != null
          && !measurementIndexMap.containsKey(measurementSchema.getMeasurementName())) {
        measurementIndexMap.put(measurementSchema.getMeasurementName(), schemaList.size());
        schemaList.add(measurementSchema);
        newDataTypes.add(measurementSchema.getType());
      }
    }
    list.extendColumns(newDataTypes);
  }

  public long[] getAnySatisfiedTimestamp(
      List<List<TimeRange>> deletionList,
      List<BitMap> bitMaps,
      boolean ignoreAllNullRows,
      Filter globalTimeFilter) {
    BitMap columnHasNonNullValue = new BitMap(schemaList.size());
    AtomicInteger hasNonNullValueColumnCount = new AtomicInteger(0);
    Map<Long, BitMap> timestampWithBitmap = new TreeMap<>();

    getAnySatisfiedTimestamp(
        list,
        deletionList,
        ignoreAllNullRows,
        timestampWithBitmap,
        globalTimeFilter,
        columnHasNonNullValue,
        hasNonNullValueColumnCount);
    for (int i = 0;
        i < sortedList.size() && hasNonNullValueColumnCount.get() < schemaList.size();
        i++) {
      if (!ignoreAllNullRows && !timestampWithBitmap.isEmpty()) {
        // count devices in table model
        break;
      }
      getAnySatisfiedTimestamp(
          sortedList.get(i),
          deletionList,
          ignoreAllNullRows,
          timestampWithBitmap,
          globalTimeFilter,
          columnHasNonNullValue,
          hasNonNullValueColumnCount);
    }

    long[] timestamps = new long[timestampWithBitmap.size()];
    int idx = 0;
    for (Map.Entry<Long, BitMap> entry : timestampWithBitmap.entrySet()) {
      timestamps[idx++] = entry.getKey();
      bitMaps.add(entry.getValue());
    }
    return timestamps;
  }

  private void getAnySatisfiedTimestamp(
      AlignedTVList alignedTVList,
      List<List<TimeRange>> valueColumnsDeletionList,
      boolean ignoreAllNullRows,
      Map<Long, BitMap> timestampWithBitmap,
      Filter globalTimeFilter,
      BitMap columnHasNonNullValue,
      AtomicInteger hasNonNullValueColumnCount) {
    if (globalTimeFilter != null
        && !globalTimeFilter.satisfyStartEndTime(
            alignedTVList.getMinTime(), alignedTVList.getMaxTime())) {
      return;
    }
    BitMap allValueColDeletedMap = alignedTVList.getAllValueColDeletedMap();
    int rowCount = alignedTVList.rowCount();
    List<int[]> valueColumnDeleteCursor = new ArrayList<>();
    if (valueColumnsDeletionList != null) {
      valueColumnsDeletionList.forEach(x -> valueColumnDeleteCursor.add(new int[] {0}));
    }

    // example:
    // globalTimeFilter:null, ignoreAllNullRows: true
    // tvList:
    // time s1    s2    s3
    // 1    1     null  null
    // 2    null  1     null
    // 2    1     1     null
    // 3    1     null  null
    // 4    1     null  1
    // timestampWithBitmap:
    // timestamp: 1 bitmap: 011
    // timestamp: 2 bitmap: 101
    // timestamp: 4 bitmap: 110
    List<long[]> timestampsList = alignedTVList.getTimestamps();
    List<int[]> indicesList = alignedTVList.getIndices();
    int row = -1;
    for (int i = 0; i < timestampsList.size(); i++) {
      long[] timestamps = timestampsList.get(i);
      int[] indices = indicesList == null ? null : indicesList.get(i);
      int limit = (i == timestampsList.size() - 1) ? rowCount - i * ARRAY_SIZE : ARRAY_SIZE;
      for (int j = 0; j < limit; j++) {
        row++;
        // the row is deleted
        if (allValueColDeletedMap != null && allValueColDeletedMap.isMarked(row)) {
          continue;
        }
        long timestamp = timestamps[j];
        if (globalTimeFilter != null && !globalTimeFilter.satisfy(timestamp, null)) {
          continue;
        }

        // Note that this method will only perform bitmap unmarking on the first occurrence of a
        // non-null value in multiple timestamps for the same column.
        BitMap currentRowNullValueBitmap = null;
        for (int column = 0; column < schemaList.size(); column++) {
          if (alignedTVList.isNullValue(indices == null ? row : indices[j], column)) {
            continue;
          }

          // skip deleted row
          if (valueColumnsDeletionList != null && !valueColumnsDeletionList.isEmpty()) {
            List<TimeRange> columnDeletionList = valueColumnsDeletionList.get(column);
            int[] deleteCursor = valueColumnDeleteCursor.get(column);
            if (columnDeletionList != null && !columnDeletionList.isEmpty()) {
              if (!alignedTVList.isSorted()) {
                deleteCursor[0] = 0;
              }
              if (isPointDeleted(timestamp, columnDeletionList, deleteCursor)) {
                continue;
              }
            }
          }
          if (!columnHasNonNullValue.isMarked(column)) {
            hasNonNullValueColumnCount.incrementAndGet();
            columnHasNonNullValue.mark(column);
            currentRowNullValueBitmap =
                currentRowNullValueBitmap != null
                    ? currentRowNullValueBitmap
                    : timestampWithBitmap.computeIfAbsent(
                        timestamp, k -> getAllMarkedBitmap(schemaList.size()));
            currentRowNullValueBitmap.unmark(column);
          }
        }

        if (!ignoreAllNullRows) {
          timestampWithBitmap.put(
              timestamp,
              currentRowNullValueBitmap != null
                  ? currentRowNullValueBitmap
                  : getAllMarkedBitmap(schemaList.size()));
          return;
        }
        if (currentRowNullValueBitmap == null) {
          continue;
        }
        // found new column with non-null value
        timestampWithBitmap.put(timestamp, currentRowNullValueBitmap);

        if (hasNonNullValueColumnCount.get() == schemaList.size()) {
          return;
        }
      }
    }
  }

  private BitMap getAllMarkedBitmap(int size) {
    BitMap bitMap = new BitMap(size);
    bitMap.markAll();
    return bitMap;
  }

  @Override
  public AlignedTVList getWorkingTVList() {
    return list;
  }

  @Override
  public void setWorkingTVList(TVList list) {
    this.list = (AlignedTVList) list;
  }

  @Override
  public long count(boolean ignoreAllNullRows) {
    if (!ignoreAllNullRows && measurementIndexMap.isEmpty()) {
      return rowCount();
    }
    return rowCount() * measurementIndexMap.size();
  }

  @Override
  public long rowCount() {
    return sortedRowCount + list.rowCount();
  }

  public int alignedListSize() {
    return (int) rowCount();
  }

  @Override
  public IMeasurementSchema getSchema() {
    return null;
  }

  @Override
  public long getMaxTime(boolean ignoreAllNullRows) {
    if (isEmpty(ignoreAllNullRows)) {
      return Long.MIN_VALUE;
    }
    long maxTime = list.getMaxTime();
    for (AlignedTVList alignedTvList : sortedList) {
      maxTime = Math.max(maxTime, alignedTvList.getMaxTime());
    }
    return maxTime;
  }

  @Override
  public long getMinTime() {
    long minTime = list.getMinTime();
    for (AlignedTVList alignedTvList : sortedList) {
      minTime = Math.min(minTime, alignedTvList.getMinTime());
    }
    return minTime;
  }

  @Override
  public int delete(long lowerBound, long upperBound) {
    int deletedNumber = list.delete(lowerBound, upperBound);
    for (AlignedTVList alignedTvList : sortedList) {
      deletedNumber += alignedTvList.delete(lowerBound, upperBound);
    }
    return deletedNumber;
  }

  public int deleteTime(long lowerBound, long upperBound) {
    int deletedNumber = list.deleteTime(lowerBound, upperBound);
    for (AlignedTVList alignedTvList : sortedList) {
      deletedNumber += alignedTvList.deleteTime(lowerBound, upperBound);
    }
    return deletedNumber;
  }

  public Pair<Integer, Boolean> deleteDataFromAColumn(
      long lowerBound, long upperBound, String measurementId) {
    Pair<Integer, Boolean> deletePair =
        list.delete(lowerBound, upperBound, measurementIndexMap.get(measurementId));
    for (AlignedTVList alignedTvList : sortedList) {
      Pair<Integer, Boolean> p =
          alignedTvList.delete(lowerBound, upperBound, measurementIndexMap.get(measurementId));
      deletePair.left += p.left;
      deletePair.right = deletePair.right && p.right;
    }
    return deletePair;
  }

  public void removeColumn(String measurementId) {
    int columnIndex = measurementIndexMap.get(measurementId);
    list.deleteColumn(columnIndex);
    for (AlignedTVList alignedTvList : sortedList) {
      alignedTvList.deleteColumn(columnIndex);
    }
    IMeasurementSchema schemaToBeRemoved = schemaList.get(columnIndex);
    measurementIndexMap.remove(schemaToBeRemoved.getMeasurementName());
  }

  @Override
  public IChunkWriter createIChunkWriter() {
    return new AlignedChunkWriterImpl(getActiveSchemaList(), encryptParameter);
  }

  private List<IMeasurementSchema> getActiveSchemaList() {
    if (measurementIndexMap.size() == schemaList.size()) {
      return schemaList;
    }
    List<IMeasurementSchema> activeSchemaList = new ArrayList<>(measurementIndexMap.size());
    for (int i = 0; i < schemaList.size(); i++) {
      IMeasurementSchema schema = schemaList.get(i);
      Integer activeColumnIndex = measurementIndexMap.get(schema.getMeasurementName());
      if (activeColumnIndex != null && activeColumnIndex == i) {
        activeSchemaList.add(schema);
      }
    }
    return activeSchemaList;
  }

  private List<TSDataType> getDataTypes(List<IMeasurementSchema> schemaList) {
    if (schemaList == this.schemaList) {
      return dataTypes;
    }
    List<TSDataType> activeDataTypes = new ArrayList<>(schemaList.size());
    for (IMeasurementSchema schema : schemaList) {
      activeDataTypes.add(schema.getType());
    }
    return activeDataTypes;
  }

  public void encodeWorkingAlignedTVList(
      BlockingQueue<Object> ioTaskQueue,
      long maxNumberOfPointsInChunk,
      int maxNumberOfPointsInPage,
      boolean ignoreAllNullRows) {
    encodeWorkingAlignedTVList(
        ioTaskQueue,
        maxNumberOfPointsInChunk,
        maxNumberOfPointsInPage,
        ignoreAllNullRows,
        null,
        null);
  }

  public void encodeWorkingAlignedTVList(
      BlockingQueue<Object> ioTaskQueue,
      long maxNumberOfPointsInChunk,
      int maxNumberOfPointsInPage,
      boolean ignoreAllNullRows,
      long[] times) {
    encodeWorkingAlignedTVList(
        ioTaskQueue,
        maxNumberOfPointsInChunk,
        maxNumberOfPointsInPage,
        ignoreAllNullRows,
        times,
        null);
  }

  @SuppressWarnings({"squid:S6541", "squid:S3776"})
  public void encodeWorkingAlignedTVList(
      BlockingQueue<Object> ioTaskQueue,
      long maxNumberOfPointsInChunk,
      int maxNumberOfPointsInPage,
      boolean ignoreAllNullRows,
      long[] times,
      ChunkWriterPool pool) {
    List<IMeasurementSchema> activeSchemaList = getActiveSchemaList();
    if (activeSchemaList.isEmpty() && ignoreAllNullRows) {
      return;
    }

    BitMap allValueColDeletedMap;
    AlignedTVList alignedWorkingListForFlush = (AlignedTVList) workingListForFlush;

    allValueColDeletedMap =
        ignoreAllNullRows ? alignedWorkingListForFlush.getAllValueColDeletedMap() : null;

    boolean[] timeDuplicateInfo = null;

    List<List<Integer>> chunkRange = new ArrayList<>();
    // Eg. chunkRange: ((0,9,10,12),(13,15)) means this TVList contains 2 chunks,
    // 1st chunk contains 2 pages, 2nd chunk contains 1 page.
    List<Integer> pageRange = new ArrayList<>();

    int pointNumInPage = 0;
    int pointNumInChunk = 0;

    for (int sortedRowIndex = 0;
        sortedRowIndex < alignedWorkingListForFlush.rowCount();
        sortedRowIndex++) {
      long time = alignedWorkingListForFlush.getTime(sortedRowIndex);
      if (pointNumInPage == 0) {
        pageRange.add(sortedRowIndex);
      }
      pointNumInPage++;
      pointNumInChunk++;
      if (pointNumInPage == maxNumberOfPointsInPage) {
        pageRange.add(sortedRowIndex);
        pointNumInPage = 0;
      }
      if (pointNumInChunk >= maxNumberOfPointsInChunk) {
        if (pointNumInPage != 0) {
          pageRange.add(sortedRowIndex);
          pointNumInPage = 0;
        }
        chunkRange.add(pageRange);
        pageRange = new ArrayList<>();
        pointNumInChunk = 0;
      }

      int nextRowIndex = sortedRowIndex + 1;
      while (nextRowIndex < alignedWorkingListForFlush.rowCount()
          && ((allValueColDeletedMap != null
                  && allValueColDeletedMap.isMarked(
                      alignedWorkingListForFlush.getValueIndex(nextRowIndex)))
              || alignedWorkingListForFlush.isTimeDeleted(nextRowIndex))) {
        nextRowIndex++;
      }
      if (nextRowIndex != alignedWorkingListForFlush.rowCount()
          && time == alignedWorkingListForFlush.getTime(nextRowIndex)) {
        if (Objects.isNull(timeDuplicateInfo)) {
          timeDuplicateInfo = new boolean[alignedWorkingListForFlush.rowCount()];
        }
        timeDuplicateInfo[sortedRowIndex] = true;
      }
      sortedRowIndex = nextRowIndex - 1;
    }

    if (pointNumInPage != 0) {
      pageRange.add(alignedWorkingListForFlush.rowCount() - 1);
    }
    if (pointNumInChunk != 0) {
      chunkRange.add(pageRange);
    }

    handleEncoding(
        ioTaskQueue,
        chunkRange,
        timeDuplicateInfo,
        allValueColDeletedMap,
        maxNumberOfPointsInPage,
        activeSchemaList,
        timesBuffer(times, maxNumberOfPointsInPage, alignedWorkingListForFlush.rowCount()),
        pool);
  }

  private void handleEncoding(
      BlockingQueue<Object> ioTaskQueue,
      List<List<Integer>> chunkRange,
      boolean[] timeDuplicateInfo,
      BitMap allValueColDeletedMap,
      int maxNumberOfPointsInPage,
      List<IMeasurementSchema> activeSchemaList,
      long[] times,
      ChunkWriterPool pool) {
    // Flushing memtables are immutable, so this identity remains stable during encoding.
    if (activeSchemaList == schemaList) {
      handleEncodingWithoutDeletedMeasurements(
          ioTaskQueue,
          chunkRange,
          timeDuplicateInfo,
          allValueColDeletedMap,
          maxNumberOfPointsInPage,
          times,
          pool);
      return;
    }
    // The deleted-measurements path uses a different schema list, so it cannot reuse the pooled
    // writers created for the full schema list.
    handleEncodingWithDeletedMeasurements(
        ioTaskQueue,
        chunkRange,
        timeDuplicateInfo,
        allValueColDeletedMap,
        maxNumberOfPointsInPage,
        activeSchemaList,
        times);
  }

  private void handleEncodingWithoutDeletedMeasurements(
      BlockingQueue<Object> ioTaskQueue,
      List<List<Integer>> chunkRange,
      boolean[] timeDuplicateInfo,
      BitMap allValueColDeletedMap,
      int maxNumberOfPointsInPage,
      long[] times,
      ChunkWriterPool pool) {
    // No duplicate timestamps, deleted rows, or all-null rows need filtering, so avoid metadata
    // checks.
    AlignedTVList alignedWorkingListForFlush = (AlignedTVList) workingListForFlush;
    boolean hasTimeDeleted = alignedWorkingListForFlush.getTimeColDeletedMap() != null;
    if (timeDuplicateInfo == null && allValueColDeletedMap == null && !hasTimeDeleted) {
      handleEncodingWithoutDeletedMeasurementsFastPath(ioTaskQueue, chunkRange, pool);
      return;
    }

    List<TSDataType> dataTypes = alignedWorkingListForFlush.getTsDataTypes();
    List<TypeServices.AlignedTVListChunkWriter> valueWriters = new ArrayList<>(dataTypes.size());
    for (TSDataType dataType : dataTypes) {
      valueWriters.add(
          TypeServices.StorageEngine.ALIGNED_TV_LIST_CHUNK_WRITER_SERVICE.call(
              Type.fromTsDataType(dataType)));
    }
    long[] lastValidPointTimeForTimeDupCheck =
        timeDuplicateInfo == null ? null : new long[dataTypes.size()];
    int[] lastValidPointIndexForTimeDupCheck =
        timeDuplicateInfo == null ? null : new int[dataTypes.size()];
    if (lastValidPointIndexForTimeDupCheck != null) {
      Arrays.fill(lastValidPointIndexForTimeDupCheck, -1);
    }
    // Read every timestamp of a page once; the per-column loops and the time page then reuse it
    // instead of resolving the same row index for every column.
    long[] pageTimes =
        new long[Math.min(maxNumberOfPointsInPage, alignedWorkingListForFlush.rowCount())];
    for (List<Integer> pageRange : chunkRange) {
      AlignedChunkWriterImpl alignedChunkWriter = nextChunkWriter(pool);
      for (int pageNum = 0; pageNum < pageRange.size() / 2; pageNum += 1) {
        int pageStart = pageRange.get(pageNum * 2);
        int pageEnd = pageRange.get(pageNum * 2 + 1);
        int pageSpan = pageEnd - pageStart + 1;
        if (pageSpan > pageTimes.length) {
          // Deleted rows between valid ones can make a page span more rows than page points.
          pageTimes = new long[pageSpan];
        }
        for (int pageRowIndex = pageStart; pageRowIndex <= pageEnd; pageRowIndex++) {
          pageTimes[pageRowIndex - pageStart] = alignedWorkingListForFlush.getTime(pageRowIndex);
        }
        for (int columnIndex = 0; columnIndex < dataTypes.size(); columnIndex++) {
          TypeServices.AlignedTVListChunkWriter valueWriter = valueWriters.get(columnIndex);
          ValueChunkWriter valueChunkWriter =
              alignedChunkWriter.getValueChunkWriterByIndex(columnIndex);
          for (int sortedRowIndex = pageStart; sortedRowIndex <= pageEnd; sortedRowIndex++) {
            int valueIndex = alignedWorkingListForFlush.getValueIndex(sortedRowIndex);
            // skip empty row
            if (allValueColDeletedMap != null && allValueColDeletedMap.isMarked(valueIndex)) {
              continue;
            }
            // Keep value pages aligned with the time page when an entire timestamp is deleted.
            if (alignedWorkingListForFlush.isTimeDeleted(valueIndex, false)) {
              continue;
            }
            // skip time duplicated rows
            long time = pageTimes[sortedRowIndex - pageStart];
            boolean currentValueIsNull = false;
            if (timeDuplicateInfo != null) {
              currentValueIsNull = alignedWorkingListForFlush.isNullValue(valueIndex, columnIndex);
              if (!currentValueIsNull) {
                lastValidPointTimeForTimeDupCheck[columnIndex] = time;
                lastValidPointIndexForTimeDupCheck[columnIndex] = valueIndex;
              }
              if (timeDuplicateInfo[sortedRowIndex]) {
                continue;
              }
            }

            // The part of code solves the following problem:
            // Time: 1,2,2,3
            // Value: 1,2,null,null
            // When rowIndex:1, no valid duplicate value, timeDuplicateInfo:false, write(T:1,V:1)
            // When rowIndex:2, last valid point=(2,2), timeDuplicateInfo:true, skip writing value
            // When rowIndex:3, last valid point=(2,2), T:2 matches, write(T:2,V:2)
            // When rowIndex:4, last valid point=(2,2), T:3 doesn't match,
            // write(T:3,V:null)

            int originRowIndex;
            if (timeDuplicateInfo != null
                && lastValidPointIndexForTimeDupCheck[columnIndex] >= 0
                && time == lastValidPointTimeForTimeDupCheck[columnIndex]) {
              originRowIndex = lastValidPointIndexForTimeDupCheck[columnIndex];
            } else {
              originRowIndex = valueIndex;
            }

            boolean isNull =
                timeDuplicateInfo == null
                    ? alignedWorkingListForFlush.isNullValue(originRowIndex, columnIndex)
                    : originRowIndex == valueIndex && currentValueIsNull;
            valueWriter.write(
                valueChunkWriter,
                time,
                alignedWorkingListForFlush,
                originRowIndex,
                columnIndex,
                isNull);
          }
          alignedChunkWriter.nextColumn();
        }

        int pointsInPage = 0;
        for (int sortedRowIndex = pageStart; sortedRowIndex <= pageEnd; sortedRowIndex++) {
          // skip empty row
          if (((allValueColDeletedMap != null
                  && allValueColDeletedMap.isMarked(
                      alignedWorkingListForFlush.getValueIndex(sortedRowIndex)))
              || (alignedWorkingListForFlush.isTimeDeleted(sortedRowIndex)))) {
            continue;
          }
          if (Objects.isNull(timeDuplicateInfo) || !timeDuplicateInfo[sortedRowIndex]) {
            times[pointsInPage++] = pageTimes[sortedRowIndex - pageStart];
          }
        }
        alignedChunkWriter.write(times, pointsInPage, 0);
      }
      alignedChunkWriter.sealCurrentPage();
      putChunkWriter(ioTaskQueue, alignedChunkWriter, pool);
    }
  }

  private void handleEncodingWithoutDeletedMeasurementsFastPath(
      BlockingQueue<Object> ioTaskQueue, List<List<Integer>> chunkRange, ChunkWriterPool pool) {
    AlignedTVList alignedWorkingListForFlush = (AlignedTVList) workingListForFlush;
    List<TSDataType> dataTypes = alignedWorkingListForFlush.getTsDataTypes();
    // Sorting rearranges timestamps in place, so sorted row offsets map directly to these arrays.
    List<long[]> timestamps = alignedWorkingListForFlush.getTimestamps();
    List<List<Object>> values = alignedWorkingListForFlush.getValues();
    List<List<BitMap>> bitMaps = alignedWorkingListForFlush.getBitMaps();
    BitMap segmentMovedMap = alignedWorkingListForFlush.getSegmentMovedMap();
    boolean[] nulls = new boolean[ARRAY_SIZE];
    for (List<Integer> pageRange : chunkRange) {
      AlignedChunkWriterImpl alignedChunkWriter = nextChunkWriter(pool);
      for (int pageNum = 0; pageNum < pageRange.size() / 2; pageNum++) {
        int pageStart = pageRange.get(pageNum * 2);
        int pageEnd = pageRange.get(pageNum * 2 + 1);
        for (int segmentStart = pageStart; segmentStart <= pageEnd; ) {
          int arrayIndex = segmentStart / ARRAY_SIZE;
          int arrayOffset = segmentStart % ARRAY_SIZE;
          int segmentEnd = Math.min(pageEnd, (arrayIndex + 1) * ARRAY_SIZE - 1);
          int pointsInSegment = segmentEnd - segmentStart + 1;
          long[] timestampArray = timestamps.get(arrayIndex);
          boolean segmentMoved = segmentMovedMap != null && segmentMovedMap.isMarked(arrayIndex);
          for (int columnIndex = 0; columnIndex < dataTypes.size(); columnIndex++) {
            TSDataType tsDataType = dataTypes.get(columnIndex);
            ValueChunkWriter valueChunkWriter =
                alignedChunkWriter.getValueChunkWriterByIndex(columnIndex);
            List<Object> columnValues = values.get(columnIndex);
            Object valueArray = columnValues == null ? null : columnValues.get(arrayIndex);
            if (columnValues == null || (!segmentMoved && valueArray == null)) {
              // An unmoved, unmaterialized segment is all null. A moved segment can reference
              // non-null values in another array, unless the entire column is absent.
              valueChunkWriter.getPageWriter().writeNull(pointsInSegment);
            } else if (!segmentMoved) {
              BitMap columnBitMap = null;
              if (bitMaps != null && bitMaps.get(columnIndex) != null) {
                columnBitMap = bitMaps.get(columnIndex).get(arrayIndex);
              }
              if (columnBitMap == null) {
                writeValuesFromArray(
                    valueChunkWriter,
                    tsDataType,
                    timestampArray,
                    valueArray,
                    nulls,
                    arrayOffset,
                    pointsInSegment);
              } else {
                writeValuesFromArray(
                    valueChunkWriter,
                    tsDataType,
                    timestampArray,
                    valueArray,
                    columnBitMap,
                    arrayOffset,
                    pointsInSegment);
              }
            } else {
              for (int sortedRowIndex = segmentStart;
                  sortedRowIndex <= segmentEnd;
                  sortedRowIndex++) {
                int valueIndex = alignedWorkingListForFlush.getValueIndex(sortedRowIndex);
                int valueArrayIndex = valueIndex / ARRAY_SIZE;
                int valueElementIndex = valueIndex % ARRAY_SIZE;
                Object sourceValueArray = columnValues.get(valueArrayIndex);
                boolean isNull =
                    sourceValueArray == null
                        || alignedWorkingListForFlush.isNullValue(valueIndex, columnIndex);
                writeValueFromArray(
                    valueChunkWriter,
                    tsDataType,
                    timestampArray[arrayOffset + sortedRowIndex - segmentStart],
                    sourceValueArray,
                    valueElementIndex,
                    isNull);
              }
            }
          }
          alignedChunkWriter.write(timestampArray, pointsInSegment, arrayOffset);
          segmentStart = segmentEnd + 1;
        }
      }
      alignedChunkWriter.sealCurrentPage();
      putChunkWriter(ioTaskQueue, alignedChunkWriter, pool);
    }
  }

  /**
   * Reuse the timestamp buffer owned by the flush task when it is large enough. The real flush
   * pipeline allocates one buffer per aligned chunk, so the filtered encoding paths no longer
   * allocate a {@code long[]} for every page.
   */
  private static long[] timesBuffer(long[] reusable, int maxNumberOfPointsInPage, int rowCount) {
    int required = Math.min(maxNumberOfPointsInPage, rowCount);
    return reusable != null && reusable.length >= required ? reusable : new long[required];
  }

  private void writeValueFromArray(
      ValueChunkWriter valueChunkWriter,
      TSDataType dataType,
      long time,
      Object valueArray,
      int elementIndex,
      boolean isNull) {
    TypeServices.StorageEngine.VALUE_CHUNK_ARRAY_WRITER_SERVICE
        .call(Type.fromTsDataType(dataType))
        .write(valueChunkWriter, time, valueArray, elementIndex, isNull);
  }

  private void writeValuesFromArray(
      ValueChunkWriter valueChunkWriter,
      TSDataType dataType,
      long[] timestamps,
      Object valueArray,
      boolean[] nulls,
      int arrayOffset,
      int pointsInSegment) {
    TypeServices.StorageEngine.VALUE_CHUNK_ARRAY_BATCH_WRITER_SERVICE
        .call(Type.fromTsDataType(dataType))
        .write(valueChunkWriter, timestamps, valueArray, nulls, arrayOffset, pointsInSegment);
  }

  private void writeValuesFromArray(
      ValueChunkWriter valueChunkWriter,
      TSDataType dataType,
      long[] timestamps,
      Object valueArray,
      BitMap bitMap,
      int arrayOffset,
      int pointsInSegment) {
    TypeServices.StorageEngine.VALUE_CHUNK_ARRAY_BITMAP_WRITER_SERVICE
        .call(Type.fromTsDataType(dataType))
        .write(valueChunkWriter, timestamps, valueArray, bitMap, arrayOffset, pointsInSegment);
  }

  private void handleEncodingWithDeletedMeasurements(
      BlockingQueue<Object> ioTaskQueue,
      List<List<Integer>> chunkRange,
      boolean[] timeDuplicateInfo,
      BitMap allValueColDeletedMap,
      int maxNumberOfPointsInPage,
      List<IMeasurementSchema> activeSchemaList,
      long[] times) {
    AlignedTVList alignedWorkingListForFlush = (AlignedTVList) workingListForFlush;
    List<Integer> columnIndexList = buildColumnIndexList(activeSchemaList);
    long[] lastValidPointTimeForTimeDupCheck =
        timeDuplicateInfo == null ? null : new long[activeSchemaList.size()];
    int[] lastValidPointIndexForTimeDupCheck =
        timeDuplicateInfo == null ? null : new int[activeSchemaList.size()];
    if (lastValidPointIndexForTimeDupCheck != null) {
      Arrays.fill(lastValidPointIndexForTimeDupCheck, -1);
    }
    // Read every timestamp of a page once; the per-column loops and the time page then reuse it
    // instead of resolving the same row index for every column.
    long[] pageTimes =
        new long[Math.min(maxNumberOfPointsInPage, alignedWorkingListForFlush.rowCount())];
    for (List<Integer> pageRange : chunkRange) {
      AlignedChunkWriterImpl alignedChunkWriter =
          new AlignedChunkWriterImpl(activeSchemaList, encryptParameter);
      for (int pageNum = 0; pageNum < pageRange.size() / 2; pageNum += 1) {
        int pageStart = pageRange.get(pageNum * 2);
        int pageEnd = pageRange.get(pageNum * 2 + 1);
        int pageSpan = pageEnd - pageStart + 1;
        if (pageSpan > pageTimes.length) {
          // Deleted rows between valid ones can make a page span more rows than page points.
          pageTimes = new long[pageSpan];
        }
        for (int pageRowIndex = pageStart; pageRowIndex <= pageEnd; pageRowIndex++) {
          pageTimes[pageRowIndex - pageStart] = alignedWorkingListForFlush.getTime(pageRowIndex);
        }
        for (int columnIndex = 0; columnIndex < activeSchemaList.size(); columnIndex++) {
          int tvListColumnIndex = columnIndexList.get(columnIndex);
          TSDataType tsDataType = activeSchemaList.get(columnIndex).getType();
          TypeServices.AlignedTVListColumnWriter columnWriter =
              TypeServices.StorageEngine.ALIGNED_TV_LIST_COLUMN_WRITER_SERVICE.call(
                  Type.fromTsDataType(tsDataType));
          for (int sortedRowIndex = pageStart; sortedRowIndex <= pageEnd; sortedRowIndex++) {
            int valueIndex = alignedWorkingListForFlush.getValueIndex(sortedRowIndex);
            // skip empty row
            if (allValueColDeletedMap != null && allValueColDeletedMap.isMarked(valueIndex)) {
              continue;
            }
            // Keep value pages aligned with the time page when an entire timestamp is deleted.
            if (alignedWorkingListForFlush.isTimeDeleted(valueIndex, false)) {
              continue;
            }
            // skip time duplicated rows
            long time = pageTimes[sortedRowIndex - pageStart];
            boolean currentValueIsNull = true;
            if (timeDuplicateInfo != null && tvListColumnIndex >= 0) {
              currentValueIsNull =
                  alignedWorkingListForFlush.isNullValue(valueIndex, tvListColumnIndex);
              if (!currentValueIsNull) {
                lastValidPointTimeForTimeDupCheck[columnIndex] = time;
                lastValidPointIndexForTimeDupCheck[columnIndex] = valueIndex;
              }
            }
            if (timeDuplicateInfo != null) {
              if (timeDuplicateInfo[sortedRowIndex]) {
                continue;
              }
            }

            // The part of code solves the following problem:
            // Time: 1,2,2,3
            // Value: 1,2,null,null
            // When rowIndex:1, no valid duplicate value, timeDuplicateInfo:false, write(T:1,V:1)
            // When rowIndex:2, last valid point=(2,2), timeDuplicateInfo:true, skip writing value
            // When rowIndex:3, last valid point=(2,2), T:2 matches, write(T:2,V:2)
            // When rowIndex:4, last valid point=(2,2), T:3 doesn't match,
            // write(T:3,V:null)

            int originRowIndex;
            if (tvListColumnIndex >= 0
                && timeDuplicateInfo != null
                && lastValidPointIndexForTimeDupCheck[columnIndex] >= 0
                && time == lastValidPointTimeForTimeDupCheck[columnIndex]) {
              originRowIndex = lastValidPointIndexForTimeDupCheck[columnIndex];
            } else {
              originRowIndex = valueIndex;
            }

            boolean isNull;
            if (tvListColumnIndex < 0) {
              isNull = true;
            } else if (timeDuplicateInfo == null) {
              isNull = alignedWorkingListForFlush.isNullValue(originRowIndex, tvListColumnIndex);
            } else {
              isNull = originRowIndex == valueIndex && currentValueIsNull;
            }
            columnWriter.write(
                alignedChunkWriter,
                time,
                alignedWorkingListForFlush,
                originRowIndex,
                tvListColumnIndex,
                isNull);
          }
          alignedChunkWriter.nextColumn();
        }

        int pointsInPage = 0;
        for (int sortedRowIndex = pageStart; sortedRowIndex <= pageEnd; sortedRowIndex++) {
          // skip empty row
          if (((allValueColDeletedMap != null
                  && allValueColDeletedMap.isMarked(
                      alignedWorkingListForFlush.getValueIndex(sortedRowIndex)))
              || (alignedWorkingListForFlush.isTimeDeleted(sortedRowIndex)))) {
            continue;
          }
          if (Objects.isNull(timeDuplicateInfo) || !timeDuplicateInfo[sortedRowIndex]) {
            times[pointsInPage++] = pageTimes[sortedRowIndex - pageStart];
          }
        }
        alignedChunkWriter.write(times, pointsInPage, 0);
      }
      alignedChunkWriter.sealCurrentPage();
      alignedChunkWriter.clearPageWriter();
      try {
        ioTaskQueue.put(alignedChunkWriter);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public void encode(
      BlockingQueue<Object> ioTaskQueue,
      BatchEncodeInfo encodeInfo,
      long[] times,
      boolean ignoreAllNullRows) {
    encode(ioTaskQueue, encodeInfo, times, ignoreAllNullRows, null);
  }

  @Override
  public void encode(
      BlockingQueue<Object> ioTaskQueue,
      BatchEncodeInfo encodeInfo,
      long[] times,
      boolean ignoreAllNullRows,
      ChunkWriterPool pool) {
    encodeInfo.maxNumberOfPointsInChunk =
        Math.min(
            encodeInfo.maxNumberOfPointsInChunk,
            (encodeInfo.targetChunkSize / getAvgPointSizeOfLargestColumn()));

    if (TVLIST_SORT_THRESHOLD == 0) {
      encodeWorkingAlignedTVList(
          ioTaskQueue,
          encodeInfo.maxNumberOfPointsInChunk,
          encodeInfo.maxNumberOfPointsInPage,
          ignoreAllNullRows,
          times,
          pool);
      return;
    }

    List<IMeasurementSchema> activeSchemaList = getActiveSchemaList();
    if (activeSchemaList.isEmpty() && ignoreAllNullRows) {
      return;
    }

    // A pooled writer is bound to the full schema list, so only recycle it when no measurement was
    // deleted.
    ChunkWriterPool chunkWriterPool = activeSchemaList == schemaList ? pool : null;
    AlignedChunkWriterImpl alignedChunkWriter = nextChunkWriter(chunkWriterPool);

    // create MergeSortAlignedTVListIterator.
    List<AlignedTVList> alignedTvLists = new ArrayList<>(sortedList);
    alignedTvLists.add((AlignedTVList) workingListForFlush);
    List<Integer> columnIndexList = buildColumnIndexList(activeSchemaList);
    MemPointIterator timeValuePairIterator =
        MemPointIteratorFactory.create(
            getDataTypes(activeSchemaList),
            columnIndexList,
            alignedTvLists,
            ignoreAllNullRows,
            encodeInfo.maxNumberOfPointsInPage,
            null);

    while (timeValuePairIterator.hasNextBatch()) {
      timeValuePairIterator.encodeBatch(alignedChunkWriter, encodeInfo, times);
      if (encodeInfo.pointNumInPage >= encodeInfo.maxNumberOfPointsInPage) {
        alignedChunkWriter.write(times, encodeInfo.pointNumInPage, 0);
        encodeInfo.pointNumInPage = 0;
      }

      if (encodeInfo.pointNumInChunk >= encodeInfo.maxNumberOfPointsInChunk) {
        alignedChunkWriter.sealCurrentPage();
        putChunkWriter(ioTaskQueue, alignedChunkWriter, chunkWriterPool);
        alignedChunkWriter = nextChunkWriter(chunkWriterPool);
        encodeInfo.reset();
      }
    }

    // last batch of points
    if (encodeInfo.pointNumInChunk > 0) {
      if (encodeInfo.pointNumInPage > 0) {
        alignedChunkWriter.write(times, encodeInfo.pointNumInPage, 0);
      }
      alignedChunkWriter.sealCurrentPage();
      putChunkWriter(ioTaskQueue, alignedChunkWriter, chunkWriterPool);
      encodeInfo.reset();
    }
  }

  private AlignedChunkWriterImpl nextChunkWriter(ChunkWriterPool pool) {
    return pool == null
        ? (AlignedChunkWriterImpl) createIChunkWriter()
        : (AlignedChunkWriterImpl) pool.acquire();
  }

  private static void putChunkWriter(
      BlockingQueue<Object> ioTaskQueue, IChunkWriter chunkWriter, ChunkWriterPool pool) {
    if (pool == null) {
      // Release the page writer buffer when the writer is not recycled.
      ((AlignedChunkWriterImpl) chunkWriter).clearPageWriter();
    }
    try {
      ioTaskQueue.put(pool == null ? chunkWriter : new PooledChunkWriterTask(chunkWriter, pool));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void release() {
    maybeReleaseTvList(list);
    for (AlignedTVList alignedTvList : sortedList) {
      maybeReleaseTvList(alignedTvList);
    }
  }

  @Override
  public long getFirstPoint() {
    if (rowCount() == 0) {
      return Long.MAX_VALUE;
    }
    return getMinTime();
  }

  @Override
  public long getLastPoint(boolean ignoreAllNullRows) {
    if (rowCount() == 0) {
      return Long.MIN_VALUE;
    }
    return getMaxTime(ignoreAllNullRows);
  }

  @Override
  public boolean isEmpty(boolean ignoreAllNullRows) {
    if (rowCount() == 0) {
      return true;
    }
    if (ignoreAllNullRows) {
      if (measurementIndexMap.isEmpty()) {
        return true;
      }

      if (list.rowCount() > 0) {
        BitMap allValueColDeletedMap = list.getAllValueColDeletedMap();
        if (allValueColDeletedMap == null || !allValueColDeletedMap.isAllMarked()) {
          return false;
        }
      }
      for (AlignedTVList alignedTvList : sortedList) {
        if (alignedTvList.rowCount() > 0) {
          BitMap allValueColDeletedMap = alignedTvList.getAllValueColDeletedMap();
          if (allValueColDeletedMap == null || !allValueColDeletedMap.isAllMarked()) {
            return false;
          }
        }
      }
      return true;
    }
    return false;
  }

  @Override
  public int serializedSize() {
    int size = 0;
    size += Integer.BYTES;
    for (IMeasurementSchema schema : schemaList) {
      size += getSerializedSchemaSize(schema);
    }
    size += Integer.BYTES;
    for (AlignedTVList alignedTvList : sortedList) {
      size += alignedTvList.serializedSize();
    }
    size += list.serializedSize();
    return size;
  }

  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    WALWriteUtils.write(schemaList.size(), buffer);
    for (IMeasurementSchema schema : schemaList) {
      buffer.put(serializeSchemaToWALBytes(schema));
    }
    buffer.putInt(sortedList.size());
    for (AlignedTVList alignedTvList : sortedList) {
      alignedTvList.serializeToWAL(buffer);
    }
    list.serializeToWAL(buffer);
  }

  public static AlignedWritableMemChunk deserialize(DataInputStream stream) throws IOException {
    int schemaListSize = stream.readInt();
    List<IMeasurementSchema> schemaList = new ArrayList<>(schemaListSize);
    for (int i = 0; i < schemaListSize; i++) {
      IMeasurementSchema schema = MeasurementSchema.deserializeFrom(stream);
      schemaList.add(schema);
    }
    int sortedListSize = stream.readInt();
    List<AlignedTVList> sortedList = new ArrayList<>(sortedListSize);
    for (int i = 0; i < sortedListSize; i++) {
      AlignedTVList tvList = AlignedTVList.deserialize(stream);
      sortedList.add(tvList);
    }
    AlignedTVList list = AlignedTVList.deserialize(stream);
    AlignedWritableMemChunk chunk = new AlignedWritableMemChunk(schemaList, list);
    chunk.sortedList = sortedList;
    return chunk;
  }

  public static AlignedWritableMemChunk deserializeSingleTVListMemChunks(DataInputStream stream)
      throws IOException {
    int schemaListSize = stream.readInt();
    List<IMeasurementSchema> schemaList = new ArrayList<>(schemaListSize);
    for (int i = 0; i < schemaListSize; i++) {
      IMeasurementSchema schema = MeasurementSchema.deserializeFrom(stream);
      schemaList.add(schema);
    }

    AlignedTVList list = AlignedTVList.deserialize(stream);
    return new AlignedWritableMemChunk(schemaList, list);
  }

  public List<IMeasurementSchema> getSchemaList() {
    return schemaList;
  }

  public boolean isAllDeleted() {
    if (!list.isAllDeleted()) {
      return false;
    }
    for (AlignedTVList alignedTvList : sortedList) {
      if (!alignedTvList.isAllDeleted()) {
        return false;
      }
    }
    return true;
  }

  @Override
  public List<AlignedTVList> getSortedList() {
    return sortedList;
  }

  public List<Integer> buildColumnIndexList(List<IMeasurementSchema> schemaList) {
    List<Integer> columnIndexList = new ArrayList<>();
    for (IMeasurementSchema requiredMeasurementSchema : schemaList) {
      Integer measurementIndex =
          measurementIndexMap.get(requiredMeasurementSchema.getMeasurementName());
      if (measurementIndex == null) {
        columnIndexList.add(-1);
        continue;
      }
      IMeasurementSchema schemaInMemChunk = this.schemaList.get(measurementIndex);
      columnIndexList.add(
          requiredMeasurementSchema.getType().isCompatible(schemaInMemChunk.getType())
              ? measurementIndex
              : -1);
    }
    return columnIndexList;
  }

  public void checkDataType(InsertNode node) throws DataTypeInconsistentException {
    for (MeasurementSchema incomingSchema : node.getMeasurementSchemas()) {
      if (incomingSchema == null) {
        continue;
      }

      Integer index = measurementIndexMap.get(incomingSchema.getMeasurementName());
      if (index != null) {
        IMeasurementSchema existingSchema = schemaList.get(index);
        if (existingSchema.getType() != incomingSchema.getType()) {
          throw new DataTypeInconsistentException(
              existingSchema.getType(), incomingSchema.getType());
        }
      }
    }
  }

  // Choose maximum avgPointSizeOfLargestColumn among working and sorted AlignedTVList as
  // approximate calculation
  public int getAvgPointSizeOfLargestColumn() {
    int avgPointSizeOfLargestColumn = list.getAvgPointSizeOfLargestColumn();
    for (AlignedTVList alignedTVList : sortedList) {
      avgPointSizeOfLargestColumn =
          Math.max(avgPointSizeOfLargestColumn, alignedTVList.getAvgPointSizeOfLargestColumn());
    }
    return avgPointSizeOfLargestColumn;
  }

  @Override
  public void setEncryptParameter(EncryptParameter encryptParameter) {
    this.encryptParameter = encryptParameter;
  }
}
