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
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IWritableMemChunkGroup.MemSizeWriteResult;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.utils.MemUtils;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AlignedWritableMemChunkGroup implements IWritableMemChunkGroup {

  private AlignedWritableMemChunk memChunk;
  private long memSize;

  private EncryptParameter encryptParameter;

  public AlignedWritableMemChunkGroup(List<IMeasurementSchema> schemaList) {
    memChunk = new AlignedWritableMemChunk(schemaList);
  }

  public AlignedWritableMemChunkGroup(
      List<IMeasurementSchema> schemaList, EncryptParameter encryptParameter) {
    this(schemaList, encryptParameter, null);
  }

  public AlignedWritableMemChunkGroup(
      List<IMeasurementSchema> schemaList, EncryptParameter encryptParameter, String dataRegionId) {
    this.encryptParameter = encryptParameter;
    memChunk = new AlignedWritableMemChunk(schemaList, encryptParameter, dataRegionId);
  }

  @TestOnly
  public AlignedWritableMemChunkGroup(
      AlignedWritableMemChunk memChunk, List<IMeasurementSchema> schemaList) {
    this.memChunk = memChunk;
    recalculateMemSizeFromTVLists();
  }

  private AlignedWritableMemChunkGroup() {
    // Empty constructor
  }

  @Override
  public void writeTablet(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results) {
    writeTabletWithMemSizeDelta(
        times,
        columns,
        bitMaps,
        schemaList,
        start,
        end,
        results,
        new IWritableMemChunkGroup.MemSizeWriteResult());
  }

  public void writeTabletWithMemSizeDelta(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult) {
    long chunkGroupMemSizeBeforeWrite = writeResult.chunkGroupMemSizeDelta();
    memChunk.writeAlignedTabletWithMemSizeDelta(
        times, columns, bitMaps, schemaList, start, end, results, writeResult);
    memSize += writeResult.chunkGroupMemSizeDelta() - chunkGroupMemSizeBeforeWrite;
  }

  @Override
  public void writeTablet(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results,
      MemSizeWriteResult writeResult) {
    writeTabletWithMemSizeDelta(
        times, columns, bitMaps, schemaList, start, end, results, writeResult);
  }

  @Override
  public void release() {
    memChunk.release();
    memSize = 0;
  }

  @Override
  public Set<String> getMeasurements() {
    return memChunk.getAllMeasurements();
  }

  @Override
  public long count(boolean ignoreAllNullRows) {
    return memChunk.count(ignoreAllNullRows);
  }

  @Override
  public long getMemSize() {
    return memSize;
  }

  @Override
  public long calculateActualMemSizeFromTVLists() {
    return memChunk.calculateActualMemSizeFromTVLists();
  }

  @Override
  public long recalculateMemSizeFromTVLists() {
    memSize = memChunk.calculateActualMemSizeFromTVLists();
    return memSize;
  }

  /**
   * Check whether this MemChunkGroup contains a measurement. If a VECTOR_PLACEHOLDER passed from
   * outer, always return true because AlignedMemChunkGroup existing.
   */
  @Override
  public boolean contains(String measurement) {
    // used for calculate memtable size
    if (AlignedPath.VECTOR_PLACEHOLDER.equals(measurement)) {
      return true;
    }
    return memChunk.containsMeasurement(measurement);
  }

  @Override
  public void writeRow(long insertTime, Object[] objectValue, List<IMeasurementSchema> schemaList) {
    long memSizeDelta = Long.BYTES + Integer.BYTES;
    for (int columnIndex = 0; columnIndex < objectValue.length; columnIndex++) {
      Object value = objectValue[columnIndex];
      IMeasurementSchema schema = schemaList.get(columnIndex);
      if (value == null || schema == null) {
        continue;
      }
      TSDataType dataType = schema.getType();
      if (dataType.isBinary()) {
        memSizeDelta += MemUtils.getBinarySize((Binary) value);
      } else {
        memSizeDelta += dataType.getDataTypeSize();
      }
    }
    memChunk.writeAlignedPoints(insertTime, objectValue, schemaList);
    memSize += memSizeDelta;
  }

  @Override
  public Map<String, IWritableMemChunk> getMemChunkMap(boolean ignoreAllNullRows) {
    if (memChunk.count(ignoreAllNullRows) == 0) {
      return Collections.emptyMap();
    }
    return Collections.singletonMap("", memChunk);
  }

  @Override
  public boolean isEmpty(boolean ignoreAllNullRows) {
    return memChunk.isEmpty(ignoreAllNullRows) || memChunk.isAllDeleted();
  }

  @Override
  public long delete(ModEntry modEntry, boolean ignoreAllNullRows) {
    int deletedPointsNumber = 0;
    Set<String> measurements = memChunk.getAllMeasurements();
    List<String> columnsToBeRemoved = new ArrayList<>();
    for (String measurement : measurements) {
      if (!modEntry.affects(measurement)) {
        continue;
      }

      AlignedWritableMemChunk.ColumnDeletionResult deletionResult =
          memChunk.deleteDataFromAColumnWithMemSizeDelta(
              modEntry.getStartTime(), modEntry.getEndTime(), measurement);
      deletedPointsNumber += deletionResult.deletedPoints();
      memSize -= deletionResult.reclaimedMemSize();
      if (deletionResult.fullyDeleted()) {
        columnsToBeRemoved.add(measurement);
      }
    }

    for (String columnToBeRemoved : columnsToBeRemoved) {
      memChunk.removeColumn(columnToBeRemoved);
    }
    return deletedPointsNumber;
  }

  public long deleteTime(ModEntry modEntry, boolean ignoreAllNullRows) {
    IWritableMemChunk.DeletionResult deletionResult =
        memChunk.deleteTimeWithMemSizeDelta(modEntry.getStartTime(), modEntry.getEndTime());
    memSize -= deletionResult.reclaimedMemSize();
    return deletionResult.deletedPoints();
  }

  @Override
  public IWritableMemChunk getWritableMemChunk(String measurement) {
    return memChunk;
  }

  @Override
  public long getMaxTime(boolean ignoreAllNullRows) {
    return memChunk.getMaxTime(ignoreAllNullRows);
  }

  public AlignedWritableMemChunk getAlignedMemChunk() {
    return memChunk;
  }

  @Override
  public int serializedSize() {
    return memChunk.serializedSize();
  }

  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    memChunk.serializeToWAL(buffer);
  }

  @Override
  public void setEncryptParameter(EncryptParameter encryptParameter) {
    this.encryptParameter = encryptParameter;
    memChunk.setEncryptParameter(encryptParameter);
  }

  protected static AlignedWritableMemChunkGroup deserialize(DataInputStream stream)
      throws IOException {
    AlignedWritableMemChunkGroup memChunkGroup = new AlignedWritableMemChunkGroup();
    memChunkGroup.memChunk = AlignedWritableMemChunk.deserialize(stream);
    memChunkGroup.recalculateMemSizeFromTVLists();
    return memChunkGroup;
  }

  @Override
  public void checkDataType(InsertNode node) throws DataTypeInconsistentException {
    memChunk.checkDataType(node);
  }

  protected static AlignedWritableMemChunkGroup deserializeSingleTVListMemChunks(
      DataInputStream stream) throws IOException {
    AlignedWritableMemChunkGroup memChunkGroup = new AlignedWritableMemChunkGroup();
    memChunkGroup.memChunk = AlignedWritableMemChunk.deserializeSingleTVListMemChunks(stream);
    memChunkGroup.recalculateMemSizeFromTVLists();
    return memChunkGroup;
  }
}
