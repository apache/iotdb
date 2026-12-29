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
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryValue;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.util.List;
import java.util.Map;
import java.util.Set;

public interface IWritableMemChunkGroup extends WALEntryValue {

  void writeRow(long insertTime, Object[] objectValue, List<IMeasurementSchema> schemaList);

  void writeTablet(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results);

  default void writeTablet(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results,
      MemSizeWriteResult writeResult) {
    writeTablet(times, columns, bitMaps, schemaList, start, end, results);
  }

  /**
   * Overload used when the RPC decode already computed the retained binary sizes for the full
   * tablet. Implementations that can use the per-column sums may skip their second binary walk.
   */
  default void writeTablet(
      long[] times,
      Object[] columns,
      BitMap[] bitMaps,
      List<IMeasurementSchema> schemaList,
      int start,
      int end,
      TSStatus[] results,
      MemSizeWriteResult writeResult,
      long[] decodedBinarySizes) {
    writeTablet(times, columns, bitMaps, schemaList, start, end, results, writeResult);
  }

  void release();

  long count(boolean ignoreAllNullRows);

  /** Return the cached TVList-based data-size estimate, in bytes. */
  long getMemSize();

  /** Calculate the data-size estimate represented by the current TVList values. */
  long calculateActualMemSizeFromTVLists();

  /**
   * Recalculate and cache the data-size estimate after WAL recovery or snapshot deserialization.
   */
  long recalculateMemSizeFromTVLists();

  /**
   * A mutable accumulator shared through all layers of one aligned Tablet write. Device-split
   * writes add their reclamation and memory deltas to the caller-owned instance.
   *
   * @param reclaimedPhysicalTextPayloadBytes Binary payload bytes physically released from TVList
   *     arrays
   * @param reclaimedMemSizeTextPayloadBytes the subset of released payload bytes previously charged
   *     to memSize
   * @param chunkGroupMemSizeDelta cached TVList-based data-size change, including Binary payload
   *     bytes
   * @param memTableMemSizeDelta MemTable write-accounting change, excluding Binary payload bytes
   */
  final class MemSizeWriteResult {
    private int pointsInserted;
    private long reclaimedPhysicalTextPayloadBytes;
    private long reclaimedMemSizeTextPayloadBytes;
    private long chunkGroupMemSizeDelta;
    private long memTableMemSizeDelta;
    private long[] inputBinaryBytes;

    public int pointsInserted() {
      return pointsInserted;
    }

    void setPointsInserted(int pointsInserted) {
      this.pointsInserted = pointsInserted;
    }

    public long reclaimedPhysicalTextPayloadBytes() {
      return reclaimedPhysicalTextPayloadBytes;
    }

    void addReclaimedPhysicalTextPayloadBytes(long reclaimedBytes) {
      reclaimedPhysicalTextPayloadBytes += reclaimedBytes;
    }

    public long reclaimedMemSizeTextPayloadBytes() {
      return reclaimedMemSizeTextPayloadBytes;
    }

    void addReclaimedMemSizeTextPayloadBytes(long reclaimedBytes) {
      reclaimedMemSizeTextPayloadBytes += reclaimedBytes;
    }

    public long chunkGroupMemSizeDelta() {
      return chunkGroupMemSizeDelta;
    }

    void addChunkGroupMemSizeDelta(long memSizeDelta) {
      chunkGroupMemSizeDelta += memSizeDelta;
    }

    long[] inputBinaryBytes() {
      return inputBinaryBytes;
    }

    void setInputBinaryBytes(long[] inputBinaryBytes) {
      this.inputBinaryBytes = inputBinaryBytes;
    }

    public long memTableMemSizeDelta() {
      return memTableMemSizeDelta;
    }

    void addMemTableMemSizeDelta(long memSizeDelta) {
      memTableMemSizeDelta += memSizeDelta;
    }
  }

  boolean contains(String measurement);

  Set<String> getMeasurements();

  Map<String, IWritableMemChunk> getMemChunkMap(boolean ignoreAllNullRows);

  boolean isEmpty(boolean ignoreAllNullRows);

  long delete(ModEntry modEntry, boolean ignoreAllNullRows);

  long deleteTime(ModEntry modEntry, boolean ignoreAllNullRows);

  IWritableMemChunk getWritableMemChunk(String measurement);

  long getMaxTime(boolean ignoreAllNullRows);

  void setEncryptParameter(EncryptParameter encryptParameter);

  void checkDataType(InsertNode node) throws DataTypeInconsistentException;
}
