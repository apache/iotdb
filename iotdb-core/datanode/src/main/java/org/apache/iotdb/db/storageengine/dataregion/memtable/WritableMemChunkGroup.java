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
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALWriteUtils;
import org.apache.iotdb.db.utils.BitMapUtils;
import org.apache.iotdb.db.utils.MemUtils;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

public class WritableMemChunkGroup implements IWritableMemChunkGroup {

  private Map<String, IWritableMemChunk> memChunkMap;
  // Cached byte estimates by measurement, used to remove whole chunks without rescanning them.
  private final Map<String, Long> memSizeByMeasurement = new HashMap<>();
  private long memSize;
  private EncryptParameter encryptParameter;

  public WritableMemChunkGroup() {
    memChunkMap = new HashMap<>();
    encryptParameter = EncryptUtils.getEncryptParameter();
  }

  public WritableMemChunkGroup(EncryptParameter encryptParameter) {
    memChunkMap = new HashMap<>();
    this.encryptParameter = encryptParameter;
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
    writeTablet(times, columns, bitMaps, schemaList, start, end, results, null);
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
    writeTablet(times, columns, bitMaps, schemaList, start, end, results, writeResult, null);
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
      MemSizeWriteResult writeResult,
      long[] decodedBinarySizes) {
    long chunkGroupMemSizeDelta = 0;
    long memTableMemSizeDelta = 0;
    for (int i = 0; i < columns.length; i++) {
      if (columns[i] == null || schemaList.get(i) == null) {
        continue;
      }
      IWritableMemChunk memChunk = createMemChunkIfNotExistAndGet(schemaList.get(i));
      memChunk.writeNonAlignedTablet(
          times,
          columns[i],
          bitMaps == null ? null : bitMaps[i],
          schemaList.get(i).getType(),
          start,
          end);
      TSDataType dataType = schemaList.get(i).getType();
      boolean binary = dataType.isBinary();
      long valueMemSize = Long.BYTES + dataType.getDataTypeSize();
      BitMap bitMap = bitMaps == null ? null : bitMaps[i];
      // TVList compacts bitmap-marked rows, so account only the input positions it retains.
      int rows = end - start;
      long retainedRows =
          bitMap == null ? rows : rows - BitMapUtils.countMarked(bitMap, start, rows);
      long memSizeDelta = retainedRows * valueMemSize;
      memTableMemSizeDelta += memSizeDelta;
      if (binary) {
        long cachedBinarySize =
            decodedBinarySizes != null && i < decodedBinarySizes.length
                ? decodedBinarySizes[i]
                : -1L;
        if (cachedBinarySize >= 0) {
          memSizeDelta += cachedBinarySize;
        } else {
          Binary[] binaryValues = (Binary[]) columns[i];
          if (bitMap == null) {
            for (int rowIndex = start; rowIndex < end; rowIndex++) {
              Binary value = binaryValues[rowIndex];
              if (value != null) {
                memSizeDelta += MemUtils.getBinarySize(value);
              }
            }
          } else {
            byte[] bits = bitMap.getByteArray();
            for (int rowIndex = start; rowIndex < end; rowIndex++) {
              if ((bits[rowIndex >>> 3] & (1 << (rowIndex & 7))) == 0) {
                Binary value = binaryValues[rowIndex];
                if (value != null) {
                  memSizeDelta += MemUtils.getBinarySize(value);
                }
              }
            }
          }
        }
      }
      addMemSize(schemaList.get(i).getMeasurementName(), memSizeDelta);
      chunkGroupMemSizeDelta += memSizeDelta;
    }
    if (writeResult != null) {
      writeResult.addChunkGroupMemSizeDelta(chunkGroupMemSizeDelta);
      writeResult.addMemTableMemSizeDelta(memTableMemSizeDelta);
    }
  }

  private IWritableMemChunk createMemChunkIfNotExistAndGet(IMeasurementSchema schema) {
    String measurementName = schema.getMeasurementName();
    IWritableMemChunk memChunk = memChunkMap.get(measurementName);
    if (memChunk != null) {
      return memChunk;
    }
    return memChunkMap.computeIfAbsent(
        measurementName, k -> new WritableMemChunk(schema, encryptParameter));
  }

  @Override
  public void release() {
    for (IWritableMemChunk memChunk : memChunkMap.values()) {
      memChunk.release();
    }
    memSize = 0;
    memSizeByMeasurement.clear();
  }

  @Override
  public Set<String> getMeasurements() {
    return memChunkMap.keySet();
  }

  @Override
  public long count(boolean ignoreAllNullRows) {
    long count = 0;
    for (IWritableMemChunk memChunk : memChunkMap.values()) {
      count += memChunk.count(ignoreAllNullRows);
    }
    return count;
  }

  @Override
  public long getMemSize() {
    return memSize;
  }

  @Override
  public long calculateActualMemSizeFromTVLists() {
    long actualMemSize = 0;
    for (IWritableMemChunk memChunk : memChunkMap.values()) {
      actualMemSize += memChunk.calculateActualMemSizeFromTVLists();
    }
    return actualMemSize;
  }

  @Override
  public long recalculateMemSizeFromTVLists() {
    memSize = 0;
    memSizeByMeasurement.clear();
    for (Map.Entry<String, IWritableMemChunk> entry : memChunkMap.entrySet()) {
      long chunkMemSize = entry.getValue().calculateActualMemSizeFromTVLists();
      memSizeByMeasurement.put(entry.getKey(), chunkMemSize);
      memSize += chunkMemSize;
    }
    return memSize;
  }

  @Override
  public boolean contains(String measurement) {
    return memChunkMap.containsKey(measurement);
  }

  @Override
  public void writeRow(long insertTime, Object[] objectValue, List<IMeasurementSchema> schemaList) {
    for (int i = 0; i < objectValue.length; i++) {
      if (objectValue[i] == null || schemaList.get(i) == null) {
        continue;
      }
      IWritableMemChunk memChunk = createMemChunkIfNotExistAndGet(schemaList.get(i));
      memChunk.writeNonAlignedPoint(insertTime, objectValue[i]);
      addMemSize(
          schemaList.get(i).getMeasurementName(),
          MemUtils.getRecordSize(schemaList.get(i).getType(), objectValue[i], true));
    }
  }

  private void addMemSize(String measurement, long memSizeDelta) {
    memSize += memSizeDelta;
    memSizeByMeasurement.merge(measurement, memSizeDelta, Long::sum);
  }

  @Override
  public Map<String, IWritableMemChunk> getMemChunkMap(boolean ignoreAllNullRows) {
    // a group of non-aligned chunks never stores all-null rows, so ignoreAllNullRows makes no
    // difference
    return memChunkMap;
  }

  @Override
  public boolean isEmpty(boolean ignoreAllNullRows) {
    return memChunkMap.isEmpty() || count(ignoreAllNullRows) == 0;
  }

  @Override
  public long delete(ModEntry modEntry, boolean ignoreAllNullRows) {
    Iterator<Entry<String, IWritableMemChunk>> iter = memChunkMap.entrySet().iterator();
    long deletedPointsNumber = 0;
    while (iter.hasNext()) {
      Entry<String, IWritableMemChunk> entry = iter.next();
      if (!modEntry.affects(entry.getKey())) {
        continue;
      }

      IWritableMemChunk chunk = entry.getValue();
      long chunkMemSize = memSizeByMeasurement.getOrDefault(entry.getKey(), 0L);
      if (modEntry.getStartTime() == Long.MIN_VALUE && modEntry.getEndTime() == Long.MAX_VALUE) {
        iter.remove();
        deletedPointsNumber += chunk.count(ignoreAllNullRows);
        chunk.release();
        memSize -= chunkMemSize;
        memSizeByMeasurement.remove(entry.getKey());
      } else {
        IWritableMemChunk.DeletionResult deletionResult =
            chunk.deleteWithMemSizeDelta(modEntry.getStartTime(), modEntry.getEndTime());
        deletedPointsNumber += deletionResult.deletedPoints();
        if (chunk.count(ignoreAllNullRows) == 0) {
          iter.remove();
          memSize -= chunkMemSize;
          memSizeByMeasurement.remove(entry.getKey());
        } else {
          memSize -= deletionResult.reclaimedMemSize();
          memSizeByMeasurement.put(
              entry.getKey(), chunkMemSize - deletionResult.reclaimedMemSize());
        }
      }
    }
    return deletedPointsNumber;
  }

  @Override
  public long deleteTime(ModEntry modEntry, boolean ignoreAllNullRows) {
    return delete(modEntry, ignoreAllNullRows);
  }

  @Override
  public IWritableMemChunk getWritableMemChunk(String measurement) {
    if (!memChunkMap.containsKey(measurement)) {
      return null;
    }
    return memChunkMap.get(measurement);
  }

  @Override
  public long getMaxTime(boolean ignoreAllNullRows) {
    long maxTime = Long.MIN_VALUE;
    for (IWritableMemChunk memChunk : memChunkMap.values()) {
      maxTime = Math.max(maxTime, memChunk.getMaxTime(ignoreAllNullRows));
    }
    return maxTime;
  }

  @Override
  public int serializedSize() {
    int size = 0;
    size += Integer.BYTES;
    for (Map.Entry<String, IWritableMemChunk> entry : memChunkMap.entrySet()) {
      size += WALWriteUtils.sizeToWrite(entry.getKey());
      size += entry.getValue().serializedSize();
    }
    return size;
  }

  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    buffer.putInt(memChunkMap.size());
    for (Map.Entry<String, IWritableMemChunk> entry : memChunkMap.entrySet()) {
      WALWriteUtils.write(entry.getKey(), buffer);
      IWritableMemChunk memChunk = entry.getValue();
      memChunk.serializeToWAL(buffer);
    }
  }

  @Override
  public void setEncryptParameter(EncryptParameter encryptParameter) {
    this.encryptParameter = encryptParameter;
    for (IWritableMemChunk memChunk : memChunkMap.values()) {
      memChunk.setEncryptParameter(encryptParameter);
    }
  }

  public static WritableMemChunkGroup deserialize(DataInputStream stream) throws IOException {
    WritableMemChunkGroup memChunkGroup = new WritableMemChunkGroup();
    int memChunkMapSize = stream.readInt();
    for (int i = 0; i < memChunkMapSize; ++i) {
      String measurement = ReadWriteIOUtils.readString(stream);
      IWritableMemChunk memChunk = WritableMemChunk.deserialize(stream);
      memChunkGroup.memChunkMap.put(measurement, memChunk);
    }
    memChunkGroup.recalculateMemSizeFromTVLists();
    return memChunkGroup;
  }

  @Override
  public void checkDataType(InsertNode node) throws DataTypeInconsistentException {
    for (MeasurementSchema incomingSchema : node.getMeasurementSchemas()) {
      if (incomingSchema == null) {
        continue;
      }

      IWritableMemChunk memChunk = memChunkMap.get(incomingSchema.getMeasurementName());
      if (memChunk != null && memChunk.getSchema().getType() != incomingSchema.getType()) {
        throw new DataTypeInconsistentException(
            memChunk.getWorkingTVList().getDataType(), incomingSchema.getType());
      }
    }
  }

  public static WritableMemChunkGroup deserializeSingleTVListMemChunks(DataInputStream stream)
      throws IOException {
    WritableMemChunkGroup memChunkGroup = new WritableMemChunkGroup();
    int memChunkMapSize = stream.readInt();
    for (int i = 0; i < memChunkMapSize; ++i) {
      String measurement = ReadWriteIOUtils.readString(stream);
      IWritableMemChunk memChunk = WritableMemChunk.deserializeSingleTVListMemChunks(stream);
      memChunkGroup.memChunkMap.put(measurement, memChunk);
    }
    memChunkGroup.recalculateMemSizeFromTVLists();
    return memChunkGroup;
  }
}
