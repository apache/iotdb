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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushStatus;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IChunkHandle;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryValue;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryBlock;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryManager;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * IMemTable is designed to store data points which are not flushed into TsFile yet. An instance of
 * IMemTable maintains all series belonging to one StorageGroup, corresponding to one
 * StorageGroupProcessor.<br>
 * The concurrent control of IMemTable is based on the concurrent control of StorageGroupProcessor,
 * i.e., Writing and querying operations must already have gotten writeLock and readLock
 * respectively.<br>
 */
public interface IMemTable extends WALEntryValue {

  Map<IDeviceID, IWritableMemChunkGroup> getMemTableMap();

  void write(
      IDeviceID deviceId,
      List<IMeasurementSchema> schemaList,
      long insertTime,
      Object[] objectValue);

  void writeAlignedRow(
      IDeviceID deviceId,
      List<IMeasurementSchema> schemaList,
      long insertTime,
      Object[] objectValue);

  /**
   * @param ignoreAllNullRows whether rows whose values are all null should be ignored, it is
   *     determined by the data model of the database the memtable belongs to
   * @return the number of points
   */
  long size(boolean ignoreAllNullRows);

  /**
   * @return memory usage
   */
  long memSize();

  void setWriteMemoryManager(WriteMemoryManager manager);

  WriteMemoryBlock getArrayMemoryBlock();

  WriteMemoryBlock getBinaryMemoryBlock();

  WriteMemoryBlock getStructureMemoryBlock();

  /** Adds TVList array memory; containers and Binary payload have separate blocks. */
  void addTVListRamCost(long cost);

  /** only used when mem control enabled */
  void releaseTVListRamCost(long cost);

  /** only used when mem control enabled */
  long getTVListsRamCost();

  int getSeriesNumber();

  long getTotalPointsNum();

  long getTotalValueCount();

  long getNullValueCount();

  /**
   * @return the ratio of null values to all valid values written into this MemTable
   */
  double getNullValueRatio();

  /**
   * insert into this memtable
   *
   * @param insertRowNode insertRowNode
   */
  int insert(InsertRowNode insertRowNode);

  int insertAlignedRow(InsertRowNode insertRowNode);

  /**
   * insert tablet into this memtable. The rows to be inserted are in the range [start, end). Null
   * value in each column values will be replaced by the subsequent non-null value, e.g., {1, null,
   * 3, null, 5} will be {1, 3, 5, null, 5}
   *
   * @param insertTabletNode insertTabletNode
   * @param start included
   * @param end excluded
   */
  int insertTablet(InsertTabletNode insertTabletNode, int start, int end)
      throws WriteProcessException;

  int insertAlignedTablet(InsertTabletNode insertTabletNode, int start, int end, TSStatus[] results)
      throws WriteProcessException;

  IWritableMemChunkGroup.MemSizeWriteResult insertAlignedTabletWithMemoryDelta(
      InsertTabletNode insertTabletNode, int start, int end, TSStatus[] results)
      throws WriteProcessException;

  default int insertAlignedTablet(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      TSStatus[] results,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs)
      throws WriteProcessException {
    return insertAlignedTablet(insertTabletNode, start, end, results);
  }

  default int insertAlignedTablet(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      TSStatus[] results,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult)
      throws WriteProcessException {
    return insertAlignedTablet(insertTabletNode, start, end, results, deviceEndOffsetPairs);
  }

  ReadOnlyMemChunk query(
      QueryContext context,
      IFullPath fullPath,
      long ttlLowerBound,
      List<Pair<ModEntry, IMemTable>> modsToMemtabled,
      Filter globalTimeFilter)
      throws IOException, QueryProcessException, MetadataException;

  void queryForSeriesRegionScan(
      IFullPath fullPath,
      long ttlLowerBound,
      Map<String, List<IChunkMetadata>> chunkMetadataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<Pair<ModEntry, IMemTable>> modsToMemtabled,
      Filter globalTimeFilter)
      throws IOException, QueryProcessException, MetadataException;

  void queryForDeviceRegionScan(
      IDeviceID deviceID,
      boolean isAligned,
      long ttlLowerBound,
      Map<String, List<IChunkMetadata>> chunkMetadataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<Pair<ModEntry, IMemTable>> modsToMemtabled,
      Filter globalTimeFilter)
      throws IOException, QueryProcessException, MetadataException;

  /** putBack all the memory resources. */
  void clear();

  boolean isEmpty();

  /**
   * Delete data in the MemTable according to the modEntry.
   *
   * @return
   */
  long delete(ModEntry modEntry, boolean ignoreAllNullRows);

  /**
   * Make a copy of this MemTable.
   *
   * @return a MemTable with the same data as this one.
   */
  IMemTable copy();

  boolean isSignalMemTable();

  void setShouldFlush();

  boolean shouldFlush();

  /** release resource of this memtable */
  void release();

  /** must guarantee the device exists in the work memtable only used when mem control enabled */
  boolean chunkNotExist(IDeviceID deviceId, String measurement);

  /** only used when mem control enabled */
  IWritableMemChunk getWritableMemChunk(IDeviceID deviceId, String measurement);

  /** only used when mem control enabled */
  void addTextDataSize(long textDataIncrement);

  /** Recalculate the data-size estimate from the current TVList contents after WAL recovery. */
  void recalculateMemSizeFromTVLists();

  /** only used when mem control enabled */
  void releaseTextDataSize(long textDataDecrement);

  long getMaxPlanIndex();

  long getMinPlanIndex();

  long getMemTableId();

  long getCreatedTime();

  long getUpdateTime();

  FlushStatus getFlushStatus();

  void setFlushStatus(FlushStatus flushStatus);

  Map<IDeviceID, Long> getMaxTime(boolean ignoreAllNullRows);

  String getDatabase();

  String getDataRegionId();

  void setDatabaseAndDataRegionId(String database, String dataRegionId);

  EncryptParameter getEncryptParameter();

  void setEncryptParameter(EncryptParameter encryptParameter);

  void checkDataType(InsertNode node) throws DataTypeInconsistentException;
}
