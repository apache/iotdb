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

package org.apache.iotdb.db.queryengine.plan.planner.plan.node.write;

import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.IPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.exception.query.OutOfTTLException;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.WritePlanNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AbstractMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedWritableMemChunkGroup;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IWritableMemChunkGroup;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.utils.BitMapUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

public class RelationalInsertTabletNode extends InsertTabletNode {

  // deviceId cache for Table-view insertion
  private IDeviceID[] deviceIDs;

  private boolean singleDevice;

  // Rows and TAG columns are final once the node enters partitioning and execution.
  private List<Pair<IDeviceID, Integer>> deviceRanges;

  public RelationalInsertTabletNode(
      PlanNodeId id,
      PartialPath devicePath,
      boolean isAligned,
      String[] measurements,
      TSDataType[] dataTypes,
      MeasurementSchema[] measurementSchemas,
      long[] times,
      BitMap[] bitMaps,
      Object[] columns,
      int rowCount,
      TsTableColumnCategory[] columnCategories) {
    super(
        id,
        devicePath,
        isAligned,
        measurements,
        dataTypes,
        measurementSchemas,
        times,
        bitMaps,
        columns,
        rowCount);
    setColumnCategories(columnCategories);
  }

  public RelationalInsertTabletNode(PlanNodeId id) {
    super(id);
  }

  @TestOnly
  public RelationalInsertTabletNode(
      PlanNodeId id,
      PartialPath devicePath,
      boolean isAligned,
      String[] measurements,
      TSDataType[] dataTypes,
      long[] times,
      BitMap[] bitMaps,
      Object[] columns,
      int rowCount,
      TsTableColumnCategory[] columnCategories) {
    super(id, devicePath, isAligned, measurements, dataTypes, times, bitMaps, columns, rowCount);
    setColumnCategories(columnCategories);
  }

  public void setSingleDevice() {
    this.singleDevice = true;
  }

  public boolean isSingleDevice() {
    return singleDevice;
  }

  public List<Binary[]> getObjectColumns() {
    List<Binary[]> objectColumns = new ArrayList<>();
    for (int i = 0;
        columns != null && dataTypes != null && i < columns.length && i < dataTypes.length;
        i++) {
      if (dataTypes[i] == TSDataType.OBJECT) {
        objectColumns.add((Binary[]) columns[i]);
      }
    }
    return objectColumns;
  }

  @Override
  public IDeviceID getDeviceID(int rowIdx) {
    if (singleDevice) {
      if (deviceIDs == null) {
        deviceIDs = new IDeviceID[1];
      }
      if (deviceIDs[0] == null) {
        final List<Integer> presentTagColumnIndices = getPresentTagColumnIndices();
        String[] deviceIdSegments = new String[presentTagColumnIndices.size() + 1];
        deviceIdSegments[0] = this.getTableName();
        for (int i = 0; i < presentTagColumnIndices.size(); i++) {
          final Integer columnIndex = presentTagColumnIndices.get(i);
          Object idSeg = getColumnValue(columnIndex, 0);
          boolean isNull = isNullValue(columnIndex, 0);
          deviceIdSegments[i + 1] = !isNull && idSeg != null ? idSeg.toString() : null;
        }
        deviceIDs[0] = Factory.DEFAULT_FACTORY.create(deviceIdSegments);
      }
      return deviceIDs[0];
    }
    if (deviceIDs == null) {
      deviceIDs = new IDeviceID[rowCount];
    }
    if (deviceIDs[rowIdx] == null) {
      final List<Integer> presentTagColumnIndices = getPresentTagColumnIndices();
      String[] deviceIdSegments = new String[presentTagColumnIndices.size() + 1];
      deviceIdSegments[0] = this.getTableName();
      for (int i = 0; i < presentTagColumnIndices.size(); i++) {
        final Integer columnIndex = presentTagColumnIndices.get(i);
        Object idSeg = getColumnValue(columnIndex, rowIdx);
        boolean isNull = isNullValue(columnIndex, rowIdx);
        deviceIdSegments[i + 1] = !isNull && idSeg != null ? idSeg.toString() : null;
      }
      IDeviceID currentDeviceId = Factory.DEFAULT_FACTORY.create(deviceIdSegments);
      if (rowIdx > 0 && currentDeviceId.equals(deviceIDs[rowIdx - 1])) {
        deviceIDs[rowIdx] = deviceIDs[rowIdx - 1];
      } else {
        deviceIDs[rowIdx] = currentDeviceId;
      }
    }

    return deviceIDs[rowIdx];
  }

  private List<Integer> getPresentTagColumnIndices() {
    final List<Integer> presentTagColumnIndices = new ArrayList<>();
    for (int i = 0; columnCategories != null && i < columnCategories.length; i++) {
      if (columnCategories[i] == TsTableColumnCategory.TAG && isTagColumnPresent(i)) {
        presentTagColumnIndices.add(i);
      }
    }
    return presentTagColumnIndices;
  }

  private boolean isTagColumnPresent(final int columnIndex) {
    return measurements != null
        && columnIndex >= 0
        && columnIndex < measurements.length
        && measurements[columnIndex] != null
        && columns != null
        && columnIndex < columns.length
        && columns[columnIndex] != null;
  }

  @Override
  public <R, C> R accept(IPlanVisitor<R, C> visitor, C context) {
    return ((PlanVisitor<R, C>) visitor).visitRelationalInsertTablet(this, context);
  }

  @Override
  protected boolean shouldSerializeMeasurement(final int index) {
    return super.shouldSerializeMeasurement(index) && hasColumnCategory(index);
  }

  @Override
  protected boolean shouldSerializeMeasurementToWAL(final int index) {
    return super.shouldSerializeMeasurementToWAL(index) && hasColumnCategory(index);
  }

  private boolean hasColumnCategory(final int index) {
    return columnCategories != null
        && index >= 0
        && index < columnCategories.length
        && columnCategories[index] != null;
  }

  private Object getColumnValue(final int columnIndex, final int rowIndex) {
    if (columns == null
        || columnIndex < 0
        || columnIndex >= columns.length
        || columns[columnIndex] == null
        || !(columns[columnIndex] instanceof Object[])) {
      return null;
    }
    final Object[] values = (Object[]) columns[columnIndex];
    return rowIndex >= 0 && rowIndex < values.length ? values[rowIndex] : null;
  }

  private boolean isNullValue(final int columnIndex, final int rowIndex) {
    return bitMaps != null
        && columnIndex >= 0
        && columnIndex < bitMaps.length
        && bitMaps[columnIndex] != null
        && bitMaps[columnIndex].isMarked(rowIndex);
  }

  @Override
  protected InsertTabletNode getEmptySplit(int count) {
    long[] subTimes = new long[count];
    final int columnSize = getColumnArrayLength();
    Object[] values = initTabletValuesForSplit(columnSize, count, dataTypes);
    BitMap[] newBitMaps = initBitmapsForSplit(columnSize, count);
    RelationalInsertTabletNode split =
        new RelationalInsertTabletNode(
            getPlanNodeId(),
            targetPath,
            isAligned,
            measurements,
            dataTypes,
            measurementSchemas,
            subTimes,
            newBitMaps,
            values,
            subTimes.length,
            columnCategories);
    if (singleDevice) {
      split.setSingleDevice();
    }
    return split;
  }

  protected Map<TRegionReplicaSet, List<Integer>> splitByReplicaSet(
      final Map<IDeviceID, PartitionSplitInfo> deviceIDSplitInfoMap, final IAnalysis analysis) {
    final Map<TRegionReplicaSet, List<Integer>> splitMap = new HashMap<>();
    final Map<IDeviceID, TDataNodeLocation> dataNodeLocationMap = new HashMap<>();

    for (final Map.Entry<IDeviceID, PartitionSplitInfo> entry : deviceIDSplitInfoMap.entrySet()) {
      final IDeviceID deviceID = entry.getKey();
      final PartitionSplitInfo splitInfo = entry.getValue();
      final List<TRegionReplicaSet> replicaSets =
          analysis
              .getDataPartitionInfo()
              .getDataRegionReplicaSetForWriting(
                  deviceID, splitInfo.timePartitionSlots, analysis.getDatabaseName());
      splitInfo.replicaSets = replicaSets;
      // collect redirectInfo
      dataNodeLocationMap.put(
          deviceID, replicaSets.get(replicaSets.size() - 1).getDataNodeLocations().get(0));
      for (int i = 0; i < replicaSets.size(); i++) {
        final List<Integer> subRanges =
            splitMap.computeIfAbsent(replicaSets.get(i), x -> new ArrayList<>());
        subRanges.add(splitInfo.ranges.get(2 * i));
        subRanges.add(splitInfo.ranges.get(2 * i + 1));
      }
    }
    final List<TDataNodeLocation> redirectNodeList = new ArrayList<>(rowCount);
    for (int i = 0; i < rowCount; i++) {
      final IDeviceID deviceId = getDeviceID(i);
      redirectNodeList.add(dataNodeLocationMap.get(deviceId));
    }
    analysis.setRedirectNodeList(redirectNodeList);
    return splitMap;
  }

  public static RelationalInsertTabletNode deserialize(ByteBuffer byteBuffer) {
    RelationalInsertTabletNode insertNode = new RelationalInsertTabletNode(new PlanNodeId(""));
    insertNode.subDeserialize(byteBuffer);
    insertNode.setPlanNodeId(PlanNodeId.deserialize(byteBuffer));
    return insertNode;
  }

  @Override
  protected void serializeAttributes(ByteBuffer byteBuffer) {
    super.serializeAttributes(byteBuffer);
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      if (shouldSerializeMeasurement(i)) {
        columnCategories[i].serialize(byteBuffer);
      }
    }
  }

  @Override
  protected void serializeAttributes(DataOutputStream stream) throws IOException {
    super.serializeAttributes(stream);
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      if (shouldSerializeMeasurement(i)) {
        columnCategories[i].serialize(stream);
      }
    }
  }

  @Override
  protected int serializedAttributesSize() {
    int size = super.serializedAttributesSize();
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      if (shouldSerializeMeasurement(i)) {
        size += Byte.BYTES;
      }
    }
    return size;
  }

  @Override
  public void subDeserialize(ByteBuffer buffer) {
    super.subDeserialize(buffer);
    TsTableColumnCategory[] columnCategories = new TsTableColumnCategory[measurements.length];
    for (int i = 0; i < measurements.length; i++) {
      columnCategories[i] = TsTableColumnCategory.deserialize(buffer);
    }
    setColumnCategories(columnCategories);
  }

  @Override
  void subSerialize(IWALByteBufferView buffer, List<int[]> rangeList) {
    subSerialize(buffer, rangeList, getEncodedSearchIndex());
  }

  @Override
  void subSerialize(IWALByteBufferView buffer, List<int[]> rangeList, long encodedSearchIndex) {
    super.subSerialize(buffer, rangeList, encodedSearchIndex);
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      if (shouldSerializeMeasurementToWAL(i)) {
        buffer.put(columnCategories[i].getCategory());
      }
    }
  }

  @Override
  protected void subDeserializeFromWAL(ByteBuffer buffer) {
    super.subDeserializeFromWAL(buffer);
    TsTableColumnCategory[] columnCategories = new TsTableColumnCategory[measurements.length];
    for (int i = 0; i < measurements.length; i++) {
      columnCategories[i] = TsTableColumnCategory.deserialize(buffer);
    }
    setColumnCategories(columnCategories);
  }

  @Override
  protected void subDeserializeFromWAL(DataInputStream stream) throws IOException {
    super.subDeserializeFromWAL(stream);
    TsTableColumnCategory[] columnCategories = new TsTableColumnCategory[measurements.length];
    for (int i = 0; i < measurements.length; i++) {
      columnCategories[i] = TsTableColumnCategory.deserialize(stream);
    }
    setColumnCategories(columnCategories);
  }

  /** Deserialize from wal */
  public static RelationalInsertTabletNode deserializeFromWAL(DataInputStream stream)
      throws IOException {
    // we do not store plan node id in wal entry
    RelationalInsertTabletNode insertNode = new RelationalInsertTabletNode(new PlanNodeId(""));
    insertNode.subDeserializeFromWAL(stream);
    return insertNode;
  }

  public static RelationalInsertTabletNode deserializeFromWAL(ByteBuffer buffer) {
    // we do not store plan node id in wal entry
    RelationalInsertTabletNode insertNode = new RelationalInsertTabletNode(new PlanNodeId(""));
    insertNode.subDeserializeFromWAL(buffer);
    return insertNode;
  }

  @Override
  int subSerializeSize(int start, int end) {
    return super.subSerializeSize(start, end) + getValidMeasurementNumberForWAL() * Byte.BYTES;
  }

  @Override
  int subSerializeSize(List<int[]> rangeList) {
    return super.subSerializeSize(rangeList) + getValidMeasurementNumberForWAL() * Byte.BYTES;
  }

  @Override
  public PlanNodeType getType() {
    return PlanNodeType.RELATIONAL_INSERT_TABLET;
  }

  @Override
  public List<Pair<IDeviceID, Integer>> splitByDevice(int start, int end) {
    if (deviceRanges == null) {
      if (singleDevice) {
        deviceRanges = Collections.singletonList(new Pair<>(getDeviceID(0), rowCount));
      } else {
        deviceRanges = new ArrayList<>();
        IDeviceID previous = getDeviceID(0);
        for (int row = 1; row < rowCount; row++) {
          IDeviceID current = getDeviceID(row);
          if (!current.equals(previous)) {
            deviceRanges.add(new Pair<>(previous, row));
            previous = current;
          }
        }
        deviceRanges.add(new Pair<>(previous, rowCount));
      }
    }
    if (start == 0 && end == rowCount) {
      return deviceRanges;
    }

    int first = findDeviceRange(start);
    int last = findDeviceRange(end - 1);
    List<Pair<IDeviceID, Integer>> result = new ArrayList<>(deviceRanges.subList(first, last + 1));
    Pair<IDeviceID, Integer> lastRange = deviceRanges.get(last);
    if (lastRange.right != end) {
      result.set(result.size() - 1, new Pair<>(lastRange.left, end));
    }
    return result;
  }

  private int findDeviceRange(int row) {
    int low = 0;
    int high = deviceRanges.size() - 1;
    while (low < high) {
      int mid = (low + high) >>> 1;
      if (deviceRanges.get(mid).right <= row) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  @Override
  public int checkTTL(TSStatus[] results, long ttl) throws OutOfTTLException {
    return checkTTLInternal(results, ttl, false);
  }

  @Override
  public String getTableName() {
    return targetPath.getFullPath();
  }

  @Override
  protected PartialPath readTargetPath(ByteBuffer buffer) {
    return new PartialPath(ReadWriteIOUtils.readString(buffer), false);
  }

  @Override
  protected PartialPath readTargetPath(DataInputStream stream) throws IOException {
    return new PartialPath(ReadWriteIOUtils.readString(stream), false);
  }

  @Override
  public void updateLastCache(final String databaseName) {
    updateLastCache(databaseName, null);
  }

  public void updateLastCache(final String databaseName, final TSStatus[] results) {
    final List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs = splitByDevice(0, rowCount);
    int startOffset = 0;
    for (final Pair<IDeviceID, Integer> deviceEndOffsetPair : deviceEndOffsetPairs) {
      final IDeviceID deviceID = deviceEndOffsetPair.getLeft();
      final int endOffset = deviceEndOffsetPair.getRight();

      final TimeValuePair[] timeValuePairs = new TimeValuePair[measurements.length];
      for (int i = 0; i < measurements.length; i++) {
        timeValuePairs[i] = composeLastTimeValuePair(i, results, startOffset, endOffset);
      }
      TableDeviceSchemaCache.getInstance()
          .updateLastCacheIfExists(
              databaseName, deviceID, measurements, measurementSchemas, timeValuePairs);

      startOffset = endOffset;
    }
  }

  @Override
  protected List<WritePlanNode> doSplit(Map<TRegionReplicaSet, List<Integer>> splitMap) {
    List<WritePlanNode> result = new ArrayList<>();

    if (splitMap.size() == 1) {
      final Entry<TRegionReplicaSet, List<Integer>> entry = splitMap.entrySet().iterator().next();
      if (entry.getValue().size() == 2) {
        // Avoid using system arraycopy when there is no need to split
        setRange(entry.getValue());
        setDataRegionReplicaSet(entry.getKey());
        result.add(this);
        return result;
      }
    }

    for (Map.Entry<TRegionReplicaSet, List<Integer>> entry : splitMap.entrySet()) {
      result.addAll(generateOneSplitList(entry));
    }
    return result;
  }

  private List<WritePlanNode> generateOneSplitList(
      Map.Entry<TRegionReplicaSet, List<Integer>> entry) {
    List<Integer> locs;
    // generate a new times and values
    locs = entry.getValue();
    int count = 0;
    for (int i = 0; i < locs.size(); i += 2) {
      int start = locs.get(i);
      int end = locs.get(i + 1);
      count += end - start;
    }

    List<WritePlanNode> result = new ArrayList<>();

    final InsertTabletNode subNode = getEmptySplit(count);
    int destLoc = 0;

    for (int k = 0; k < locs.size(); k += 2) {
      int start = locs.get(k);
      int end = locs.get(k + 1);
      final int length = end - start;

      System.arraycopy(times, start, subNode.times, destLoc, length);
      for (int i = 0; i < subNode.columns.length; i++) {
        if (hasColumnForSplit(i)) {
          if (columns[i] instanceof VariantArray source) {
            ((VariantArray) subNode.columns[i]).copyFrom(source, start, destLoc, length);
          } else {
            System.arraycopy(columns[i], start, subNode.columns[i], destLoc, length);
          }
        }
        if (subNode.bitMaps != null
            && subNode.bitMaps[i] != null
            && this.bitMaps != null
            && i < this.bitMaps.length
            && this.bitMaps[i] != null) {
          BitMap.copyOfRange(this.bitMaps[i], start, subNode.bitMaps[i], destLoc, length);
        }
      }
      destLoc += length;
    }
    subNode.setFailedMeasurementNumber(getFailedMeasurementNumber());
    subNode.setRange(locs);
    subNode.setDataRegionReplicaSet(entry.getKey());
    subNode.bitMaps = BitMapUtils.compactBitMaps(subNode.bitMaps, subNode.rowCount);
    result.add(subNode);
    return result;
  }

  public void checkDataType(
      IMemTable memTable,
      int start,
      List<Pair<IDeviceID, Integer>> deviceRanges,
      TSStatus[] results)
      throws DataTypeInconsistentException {
    for (Pair<IDeviceID, Integer> range : deviceRanges) {
      IWritableMemChunkGroup group = memTable.getMemTableMap().get(range.left);
      if (group instanceof AlignedWritableMemChunkGroup aligned) {
        aligned.getAlignedMemChunk().checkDataType(this, start, range.right, results);
      } else if (group != null) {
        group.checkDataType(this);
      }
      start = range.right;
    }
  }

  @Override
  public void checkDataType(AbstractMemTable memTable) throws DataTypeInconsistentException {
    if (rowCount > 0) {
      checkDataType(memTable, 0, splitByDevice(0, rowCount), null);
    }
  }
}
