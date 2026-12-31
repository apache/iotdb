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
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeDevicePathCache;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.schemaengine.schemaregion.utils.ResourceByPathUtils;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushStatus;
import org.apache.iotdb.db.storageengine.dataregion.flush.NotifyFlushMemTable;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IChunkHandle;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.MemAlignedChunkHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.MemChunkHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALWriteUtils;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryBlock;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryManager;
import org.apache.iotdb.db.utils.EncodingInferenceUtils;
import org.apache.iotdb.db.utils.EncryptDBUtils;
import org.apache.iotdb.db.utils.MemUtils;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Deserializer;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public abstract class AbstractMemTable implements IMemTable {

  /** Each memTable node has a unique int value identifier, init when recovering wal. */
  public static final AtomicLong memTableIdCounter = new AtomicLong(-1);

  private static final int FIXED_SERIALIZED_SIZE = Byte.BYTES + 2 * Integer.BYTES + 6 * Long.BYTES;

  /** DeviceId -> chunkGroup(MeasurementId -> chunk). */
  private final Map<IDeviceID, IWritableMemChunkGroup> memTableMap;

  private static final DeviceIDFactory deviceIDFactory = DeviceIDFactory.getInstance();

  private boolean shouldFlush = false;
  private volatile FlushStatus flushStatus = FlushStatus.WORKING;

  /** Memory size of data points, including TEXT values. */
  private long memSize = 0;

  private final long memTableId = memTableIdCounter.incrementAndGet();

  private final WriteMemoryBlock arrayMemoryBlock =
      new WriteMemoryBlock(
          "MemTable[" + memTableId + "].Arrays", WriteMemoryBlock.Category.MEMTABLE_ARRAY);
  private final WriteMemoryBlock binaryMemoryBlock =
      new WriteMemoryBlock(
          "MemTable[" + memTableId + "].Binary", WriteMemoryBlock.Category.MEMTABLE_BINARY);
  private final WriteMemoryBlock structureMemoryBlock =
      new WriteMemoryBlock(
          "MemTable[" + memTableId + "].Structure", WriteMemoryBlock.Category.MEMTABLE_STRUCTURE);
  private final WriteMemoryBlock recoveredMemoryBlock =
      new WriteMemoryBlock(
          "MemTable[" + memTableId + "].Recovered", WriteMemoryBlock.Category.MEMTABLE_RECOVERED);

  private int seriesNumber = 0;

  private long totalPointsNum = 0;

  private long totalValueCount = 0;

  private long nullValueCount = 0;

  private long totalPointsNumThreshold = 0;

  private long maxPlanIndex = Long.MIN_VALUE;

  private long minPlanIndex = Long.MAX_VALUE;

  private final long createdTime = System.currentTimeMillis();

  /** this time is updated by the timed flush, same as createdTime when the feature is disabled. */
  private long updateTime = createdTime;

  /**
   * check whether this memTable has been updated since last timed flush check, update updateTime
   * when changed
   */
  private long lastTotalPointsNum = totalPointsNum;

  private String database;
  private String dataRegionId;
  private EncryptParameter encryptParameter;

  protected ResidentSeriesCounter residentSeriesCounter;

  protected AbstractMemTable() {
    this.database = null;
    this.dataRegionId = null;
    this.memTableMap = new HashMap<>();
    this.encryptParameter = EncryptDBUtils.getSecondEncryptParamFromDatabase(null);
  }

  protected AbstractMemTable(String database, String dataRegionId) {
    this.database = database;
    this.dataRegionId = dataRegionId;
    this.memTableMap = new HashMap<>();
    this.encryptParameter = EncryptDBUtils.getSecondEncryptParamFromDatabase(database);
  }

  protected AbstractMemTable(
      String database, String dataRegionId, Map<IDeviceID, IWritableMemChunkGroup> memTableMap) {
    this.database = database;
    this.dataRegionId = dataRegionId;
    this.memTableMap = memTableMap;
    this.encryptParameter = EncryptDBUtils.getSecondEncryptParamFromDatabase(database);
  }

  @Override
  public Map<IDeviceID, IWritableMemChunkGroup> getMemTableMap() {
    return memTableMap;
  }

  /**
   * Create this MemChunk if it's not exist.
   *
   * @param deviceId device id
   * @param schemaList measurement schemaList
   * @return this MemChunkGroup
   */
  private IWritableMemChunkGroup createMemChunkGroupIfNotExistAndGet(
      IDeviceID deviceId, List<IMeasurementSchema> schemaList) {
    IWritableMemChunkGroup memChunkGroup =
        memTableMap.computeIfAbsent(deviceId, k -> new WritableMemChunkGroup(encryptParameter));
    for (IMeasurementSchema schema : schemaList) {
      if (schema != null && !memChunkGroup.contains(schema.getMeasurementName())) {
        seriesNumber++;
      }
    }
    return memChunkGroup;
  }

  private IWritableMemChunkGroup createAlignedMemChunkGroupIfNotExistAndGet(
      IDeviceID deviceId, List<IMeasurementSchema> schemaList) {
    List<IMeasurementSchema> filteredSchemaList =
        schemaList.stream().filter(Objects::nonNull).collect(Collectors.toList());
    IWritableMemChunkGroup memChunkGroup =
        memTableMap.computeIfAbsent(
            deviceId,
            k -> {
              seriesNumber += filteredSchemaList.size();
              return new AlignedWritableMemChunkGroup(
                  filteredSchemaList, encryptParameter, dataRegionId);
            });
    for (IMeasurementSchema schema : schemaList) {
      if (schema != null && !memChunkGroup.contains(schema.getMeasurementName())) {
        seriesNumber++;
      }
    }
    return memChunkGroup;
  }

  @Override
  public int insert(InsertRowNode insertRowNode) {

    String[] measurements = insertRowNode.getMeasurements();
    Object[] values = insertRowNode.getValues();

    List<IMeasurementSchema> schemaList = new ArrayList<>();
    List<TSDataType> dataTypes = new ArrayList<>();
    Object[] writableValues = new Object[measurements == null ? 0 : measurements.length];
    int nullPointsNumber = 0;
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      final boolean hasValue = values != null && i < values.length;
      final Object value = hasValue ? values[i] : null;
      // Use measurements[i] to ignore failed partial insert
      if (!insertRowNode.isValidMeasurement(i, true) || !hasValue || value == null) {
        if (hasValue && insertRowNode.isValidMeasurement(i, true) && value == null) {
          nullPointsNumber++;
        }
        schemaList.add(null);
      } else {
        IMeasurementSchema schema = insertRowNode.getMeasurementSchemas()[i];
        schemaList.add(schema);
        dataTypes.add(schema.getType());
        writableValues[i] = value;
      }
    }
    memSize +=
        MemUtils.getRowRecordSize(dataTypes, writableValues, insertRowNode.getColumnCategories());
    write(insertRowNode.getDeviceID(), schemaList, insertRowNode.getTime(), writableValues);

    int validValueCount = insertRowNode.getValidMeasurementNumber(true);
    int pointsInserted =
        validValueCount
            - (IoTDBDescriptor.getInstance().getConfig().isIncludeNullValueInWriteThroughputMetric()
                ? 0
                : nullPointsNumber);

    totalPointsNum += pointsInserted;
    totalValueCount += validValueCount;
    nullValueCount += nullPointsNumber;
    return pointsInserted;
  }

  @Override
  public int insertAlignedRow(InsertRowNode insertRowNode) {

    String[] measurements = insertRowNode.getMeasurements();
    Object[] values = insertRowNode.getValues();
    List<IMeasurementSchema> schemaList = new ArrayList<>();
    List<TSDataType> dataTypes = new ArrayList<>();
    Object[] writableValues = new Object[measurements == null ? 0 : measurements.length];
    int nullPointsNumber = 0;
    for (int i = 0; measurements != null && i < measurements.length; i++) {
      final boolean hasValue = values != null && i < values.length;
      final Object value = hasValue ? values[i] : null;
      // Use measurements[i] to ignore failed partial insert
      if (!insertRowNode.isValidMeasurement(i, true) || !hasValue || value == null) {
        if (hasValue && insertRowNode.isValidMeasurement(i, true) && value == null) {
          // do not include failed measurement to avoid a negative pointsInserted
          nullPointsNumber++;
        }
        schemaList.add(null);
        continue;
      }
      IMeasurementSchema schema = insertRowNode.getMeasurementSchemas()[i];
      schemaList.add(schema);
      dataTypes.add(schema.getType());
      writableValues[i] = value;
    }
    if (schemaList.isEmpty() && insertRowNode.getColumnCategories() == null) {
      return 0;
    }
    memSize +=
        MemUtils.getAlignedRowRecordSize(
            dataTypes, writableValues, insertRowNode.getColumnCategories());
    writeAlignedRow(
        insertRowNode.getDeviceID(), schemaList, insertRowNode.getTime(), writableValues);
    int validValueCount = insertRowNode.getValidMeasurementNumber(true);
    int pointsInserted =
        validValueCount
            - (IoTDBDescriptor.getInstance().getConfig().isIncludeNullValueInWriteThroughputMetric()
                ? 0
                : nullPointsNumber);
    totalPointsNum += pointsInserted;
    totalValueCount += validValueCount;
    nullValueCount += nullPointsNumber;
    return pointsInserted;
  }

  @Override
  public int insertTablet(InsertTabletNode insertTabletNode, int start, int end)
      throws WriteProcessException {
    try {
      int nullPointsNumber =
          computeTabletNullPointsNumber(insertTabletNode, start, end, true, null);
      IWritableMemChunkGroup.MemSizeWriteResult writeResult =
          new IWritableMemChunkGroup.MemSizeWriteResult();
      writeTabletNode(insertTabletNode, start, end, writeResult);
      memSize += writeResult.memTableMemSizeDelta();
      int validValueCount = insertTabletNode.getValidMeasurementNumber(true) * (end - start);
      int pointsInserted =
          validValueCount
              - (IoTDBDescriptor.getInstance()
                      .getConfig()
                      .isIncludeNullValueInWriteThroughputMetric()
                  ? 0
                  : nullPointsNumber);
      totalPointsNum += pointsInserted;
      totalValueCount += validValueCount;
      nullValueCount += nullPointsNumber;
      return pointsInserted;
    } catch (RuntimeException e) {
      throw new WriteProcessException(e);
    }
  }

  @Override
  public int insertAlignedTablet(
      InsertTabletNode insertTabletNode, int start, int end, TSStatus[] results)
      throws WriteProcessException {
    return insertAlignedTabletWithMemoryDelta(insertTabletNode, start, end, results)
        .pointsInserted();
  }

  @Override
  public IWritableMemChunkGroup.MemSizeWriteResult insertAlignedTabletWithMemoryDelta(
      InsertTabletNode insertTabletNode, int start, int end, TSStatus[] results)
      throws WriteProcessException {
    try {
      IWritableMemChunkGroup.MemSizeWriteResult writeResult =
          new IWritableMemChunkGroup.MemSizeWriteResult();
      insertAlignedTablet(
          insertTabletNode,
          start,
          end,
          results,
          insertTabletNode.splitByDevice(start, end),
          writeResult);
      return writeResult;
    } catch (RuntimeException e) {
      throw new WriteProcessException(e);
    }
  }

  @Override
  public int insertAlignedTablet(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      TSStatus[] results,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs)
      throws WriteProcessException {
    return insertAlignedTablet(
        insertTabletNode,
        start,
        end,
        results,
        deviceEndOffsetPairs,
        new IWritableMemChunkGroup.MemSizeWriteResult());
  }

  @Override
  public int insertAlignedTablet(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      TSStatus[] results,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult)
      throws WriteProcessException {
    try {
      int nullPointsNumber =
          computeTabletNullPointsNumber(insertTabletNode, start, end, true, results);
      if (writeResult == null) {
        writeResult = new IWritableMemChunkGroup.MemSizeWriteResult();
      }
      long memSizeDeltaBeforeWrite = writeResult.memTableMemSizeDelta();
      writeAlignedTabletInternal(
          insertTabletNode, start, end, results, deviceEndOffsetPairs, writeResult);
      // TODO-Table: what is the relation between this and TsFileProcessor.checkMemCost
      memSize += writeResult.memTableMemSizeDelta() - memSizeDeltaBeforeWrite;
      int validValueCount =
          insertTabletNode.getValidMeasurementNumber(true)
              * computeSuccessfulRowCount(results, start, end);
      int pointsInserted =
          validValueCount
              - (IoTDBDescriptor.getInstance()
                      .getConfig()
                      .isIncludeNullValueInWriteThroughputMetric()
                  ? 0
                  : nullPointsNumber);
      totalPointsNum += pointsInserted;
      totalValueCount += validValueCount;
      nullValueCount += nullPointsNumber;
      writeResult.setPointsInserted(pointsInserted);
      return writeResult.pointsInserted();
    } catch (RuntimeException e) {
      throw new WriteProcessException(e);
    }
  }

  private static int computeTabletNullPointsNumber(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      boolean countFieldOnly,
      TSStatus[] results) {
    Object[] values = insertTabletNode.getBitMaps();
    int nullPointsNumber = 0;
    if (values != null) {
      for (int i = 0;
          insertTabletNode.getMeasurements() != null
              && i < insertTabletNode.getMeasurements().length;
          i++) {
        if (!insertTabletNode.isValidMeasurement(i, countFieldOnly)
            || insertTabletNode.getColumns() == null
            || i >= insertTabletNode.getColumns().length
            || insertTabletNode.getColumns()[i] == null) {
          // do not include failed measurement to avoid a negative pointsInserted
          continue;
        }

        BitMap bitMap = i < values.length ? (BitMap) values[i] : null;
        if (bitMap != null && !bitMap.isAllUnmarked()) {
          for (int j = start; j < end; j++) {
            if (!isFailedRow(results, j) && bitMap.isMarked(j)) {
              nullPointsNumber++;
            }
          }
        }
      }
    }
    return nullPointsNumber;
  }

  private static int computeSuccessfulRowCount(TSStatus[] results, int start, int end) {
    int successfulRowCount = 0;
    for (int i = start; i < end; i++) {
      if (!isFailedRow(results, i)) {
        successfulRowCount++;
      }
    }
    return successfulRowCount;
  }

  private static boolean isFailedRow(TSStatus[] results, int index) {
    return results != null
        && results[index] != null
        && results[index].getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode();
  }

  @Override
  public void write(
      IDeviceID deviceId,
      List<IMeasurementSchema> schemaList,
      long insertTime,
      Object[] objectValue) {
    IWritableMemChunkGroup memChunkGroup =
        createMemChunkGroupIfNotExistAndGet(deviceId, schemaList);
    memChunkGroup.writeRow(insertTime, objectValue, schemaList);
  }

  @Override
  public void writeAlignedRow(
      IDeviceID deviceId,
      List<IMeasurementSchema> schemaList,
      long insertTime,
      Object[] objectValue) {
    IWritableMemChunkGroup memChunkGroup =
        createAlignedMemChunkGroupIfNotExistAndGet(deviceId, schemaList);
    memChunkGroup.writeRow(insertTime, objectValue, schemaList);
  }

  public void writeTabletNode(InsertTabletNode insertTabletNode, int start, int end) {
    writeTabletNode(insertTabletNode, start, end, null);
  }

  private void writeTabletNode(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult) {
    final int measurementSize =
        insertTabletNode.getMeasurements() == null ? 0 : insertTabletNode.getMeasurements().length;
    List<IMeasurementSchema> schemaList = new ArrayList<>(measurementSize);
    final Object[] writableColumns = new Object[measurementSize];
    final BitMap[] writableBitMaps =
        insertTabletNode.getBitMaps() == null ? null : new BitMap[measurementSize];
    for (int i = 0; i < measurementSize; i++) {
      if (!insertTabletNode.isValidMeasurement(i, true)
          || insertTabletNode.getColumns() == null
          || i >= insertTabletNode.getColumns().length
          || insertTabletNode.getColumns()[i] == null) {
        schemaList.add(null);
      } else {
        schemaList.add(insertTabletNode.getMeasurementSchemas()[i]);
        writableColumns[i] = insertTabletNode.getColumns()[i];
        if (writableBitMaps != null
            && insertTabletNode.getBitMaps() != null
            && i < insertTabletNode.getBitMaps().length) {
          writableBitMaps[i] = insertTabletNode.getBitMaps()[i];
        }
      }
    }
    IWritableMemChunkGroup memChunkGroup =
        createMemChunkGroupIfNotExistAndGet(insertTabletNode.getDeviceID(), schemaList);
    memChunkGroup.writeTablet(
        insertTabletNode.getTimes(),
        writableColumns,
        writableBitMaps,
        schemaList,
        start,
        end,
        null,
        writeResult);
  }

  private void writeAlignedTabletInternal(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      TSStatus[] results,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult) {
    final int measurementSize =
        insertTabletNode.getMeasurements() == null ? 0 : insertTabletNode.getMeasurements().length;
    List<IMeasurementSchema> schemaList = new ArrayList<>(measurementSize);
    final Object[] writableColumns = new Object[measurementSize];
    final BitMap[] writableBitMaps =
        insertTabletNode.getBitMaps() == null ? null : new BitMap[measurementSize];
    List<Integer> variants = null;
    for (int i = 0; i < measurementSize; i++) {
      if (!insertTabletNode.isValidMeasurement(i, true)
          || insertTabletNode.getColumns() == null
          || i >= insertTabletNode.getColumns().length
          || insertTabletNode.getColumns()[i] == null) {
        schemaList.add(null);
      } else {
        schemaList.add(insertTabletNode.getMeasurementSchemas()[i]);
        writableColumns[i] = insertTabletNode.getColumns()[i];
        if (writableColumns[i] instanceof VariantArray) {
          if (variants == null) {
            variants = new ArrayList<>();
          }
          variants.add(i);
        }
        if (writableBitMaps != null
            && insertTabletNode.getBitMaps() != null
            && i < insertTabletNode.getBitMaps().length) {
          writableBitMaps[i] = insertTabletNode.getBitMaps()[i];
        }
      }
    }
    if (schemaList.isEmpty() && insertTabletNode.getColumnCategories() == null) {
      return;
    }
    int splitStart = start;
    for (Pair<IDeviceID, Integer> pair : deviceEndOffsetPairs) {
      final IDeviceID deviceID = pair.left;
      int splitEnd = pair.right;
      if (variants != null) {
        // Only the schema changes. TVList reads the original row positions directly.
        for (int i : variants) {
          TSDataType type =
              MemUtils.getVariantType(
                  (VariantArray) writableColumns[i],
                  writableBitMaps == null ? null : writableBitMaps[i],
                  results,
                  splitStart,
                  splitEnd);
          if (type == null) {
            schemaList.set(i, null);
          } else if (schemaList.get(i) == null || schemaList.get(i).getType() != type) {
            schemaList.set(
                i,
                new MeasurementSchema(
                    insertTabletNode.getMeasurements()[i],
                    type,
                    EncodingInferenceUtils.getDefaultEncoding(type)));
          }
        }
      }
      IWritableMemChunkGroup memChunkGroup =
          createAlignedMemChunkGroupIfNotExistAndGet(deviceID, schemaList);
      IWritableMemChunkGroup.MemSizeWriteResult deviceWriteResult =
          new IWritableMemChunkGroup.MemSizeWriteResult();
      memChunkGroup.writeTablet(
          insertTabletNode.getTimes(),
          writableColumns,
          writableBitMaps,
          schemaList,
          splitStart,
          splitEnd,
          results,
          deviceWriteResult);
      writeResult.addMemTableMemSizeDelta(deviceWriteResult.memTableMemSizeDelta());
      writeResult.addChunkGroupMemSizeDelta(deviceWriteResult.chunkGroupMemSizeDelta());
      writeResult.addReclaimedPhysicalTextPayloadBytes(
          deviceWriteResult.reclaimedPhysicalTextPayloadBytes());
      writeResult.addReclaimedMemSizeTextPayloadBytes(
          deviceWriteResult.reclaimedMemSizeTextPayloadBytes());
      splitStart = splitEnd;
    }
  }

  @Override
  public boolean chunkNotExist(IDeviceID deviceId, String measurement) {
    IWritableMemChunkGroup memChunkGroup = memTableMap.get(deviceId);
    if (null == memChunkGroup) {
      return true;
    }
    return !memChunkGroup.contains(measurement);
  }

  @Override
  public IWritableMemChunk getWritableMemChunk(IDeviceID deviceId, String measurement) {
    IWritableMemChunkGroup memChunkGroup = memTableMap.get(deviceId);
    if (null == memChunkGroup) {
      return null;
    }
    return memChunkGroup.getWritableMemChunk(measurement);
  }

  @Override
  public int getSeriesNumber() {
    return seriesNumber;
  }

  @Override
  public long getTotalPointsNum() {
    return totalPointsNum;
  }

  @Override
  public long getTotalValueCount() {
    return totalValueCount;
  }

  @Override
  public long getNullValueCount() {
    return nullValueCount;
  }

  @Override
  public double getNullValueRatio() {
    return totalValueCount == 0 ? 0 : (double) nullValueCount / totalValueCount;
  }

  @Override
  public long size(boolean ignoreAllNullRows) {
    long sum = 0;
    for (IWritableMemChunkGroup writableMemChunkGroup : memTableMap.values()) {
      sum += writableMemChunkGroup.count(ignoreAllNullRows);
    }
    return sum;
  }

  @Override
  public long memSize() {
    return memSize;
  }

  @Override
  public void recalculateMemSizeFromTVLists() {
    long actualMemSize = 0;
    for (IWritableMemChunkGroup memChunkGroup : memTableMap.values()) {
      actualMemSize += memChunkGroup.recalculateMemSizeFromTVLists();
    }
    memSize = actualMemSize;
  }

  @Override
  public void clear() {
    memTableMap.clear();
    memSize = 0;
    seriesNumber = 0;
    totalPointsNum = 0;
    totalValueCount = 0;
    nullValueCount = 0;
    totalPointsNumThreshold = 0;
    arrayMemoryBlock.clear();
    binaryMemoryBlock.clear();
    structureMemoryBlock.clear();
    recoveredMemoryBlock.clear();
    maxPlanIndex = 0;
    minPlanIndex = 0;
  }

  @Override
  public boolean isEmpty() {
    return memTableMap.isEmpty();
  }

  @Override
  public ReadOnlyMemChunk query(
      QueryContext context,
      IFullPath fullPath,
      long ttlLowerBound,
      List<Pair<ModEntry, IMemTable>> modsToMemtable,
      Filter globalTimeFilter)
      throws IOException, QueryProcessException {
    return ResourceByPathUtils.getResourceInstance(fullPath)
        .getReadOnlyMemChunkFromMemTable(
            context, this, modsToMemtable, ttlLowerBound, globalTimeFilter);
  }

  @Override
  public void queryForSeriesRegionScan(
      IFullPath fullPath,
      long ttlLowerBound,
      Map<String, List<IChunkMetadata>> chunkMetaDataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<Pair<ModEntry, IMemTable>> modsToMemTabled,
      Filter globalTimeFilter) {

    IDeviceID deviceID = fullPath.getDeviceId();
    // Rows whose values are all null can never satisfy this read path, so they are always ignored.
    if (fullPath instanceof NonAlignedFullPath) {
      String measurementId = ((NonAlignedFullPath) fullPath).getMeasurement();

      // check If MemTable Contains this path
      if (!memTableMap.containsKey(deviceID)
          || !memTableMap.get(deviceID).contains(measurementId)) {
        return;
      }
      List<TimeRange> deletionList = new ArrayList<>();
      if (modsToMemTabled != null) {
        deletionList =
            ModificationUtils.constructDeletionList(
                fullPath.getDeviceId(), measurementId, this, modsToMemTabled, ttlLowerBound);
      }
      getMemChunkHandleFromMemTable(
          deviceID,
          measurementId,
          chunkMetaDataMap,
          memChunkHandleMap,
          deletionList,
          true,
          globalTimeFilter);
    } else {
      // check If MemTable Contains this path
      if (!memTableMap.containsKey(deviceID)) {
        return;
      }
      List<List<TimeRange>> deletionList = new ArrayList<>();
      if (modsToMemTabled != null) {
        deletionList =
            ModificationUtils.constructDeletionList(
                deviceID,
                ((AlignedFullPath) fullPath).getMeasurementList(),
                this,
                modsToMemTabled,
                ttlLowerBound);
      }

      getMemAlignedChunkHandleFromMemTable(
          deviceID,
          ((AlignedFullPath) fullPath).getSchemaList(),
          chunkMetaDataMap,
          memChunkHandleMap,
          deletionList,
          true,
          globalTimeFilter);
    }
  }

  @Override
  public void queryForDeviceRegionScan(
      IDeviceID deviceID,
      boolean isAligned,
      long ttlLowerBound,
      Map<String, List<IChunkMetadata>> chunkMetadataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<Pair<ModEntry, IMemTable>> modsToMemTabled,
      Filter globalTimeFilter) {

    Map<IDeviceID, IWritableMemChunkGroup> memTableMap = getMemTableMap();

    // check If MemTable Contains this path
    if (!memTableMap.containsKey(deviceID)) {
      return;
    }

    IWritableMemChunkGroup writableMemChunkGroup = memTableMap.get(deviceID);
    // Rows whose values are all null can never satisfy this read path, so they are always ignored.
    if (isAligned) {
      getMemAlignedChunkHandleFromMemTable(
          deviceID,
          (AlignedWritableMemChunkGroup) writableMemChunkGroup,
          chunkMetadataMap,
          memChunkHandleMap,
          ttlLowerBound,
          modsToMemTabled,
          true,
          globalTimeFilter);
    } else {
      getMemChunkHandleFromMemTable(
          deviceID,
          (WritableMemChunkGroup) writableMemChunkGroup,
          chunkMetadataMap,
          memChunkHandleMap,
          ttlLowerBound,
          modsToMemTabled,
          true,
          globalTimeFilter);
    }
  }

  private void getMemChunkHandleFromMemTable(
      IDeviceID deviceID,
      String measurementId,
      Map<String, List<IChunkMetadata>> chunkMetadataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<TimeRange> deletionList,
      boolean ignoreAllNullRows,
      Filter globalTimeFilter) {

    WritableMemChunk memChunk =
        (WritableMemChunk)
            memTableMap.get(deviceID).getMemChunkMap(ignoreAllNullRows).get(measurementId);

    if (memChunk == null) {
      return;
    }
    Optional<Long> anySatisfiedTimestamp =
        memChunk.getAnySatisfiedTimestamp(deletionList, globalTimeFilter);
    if (!anySatisfiedTimestamp.isPresent()) {
      return;
    }
    long satisfiedTimestamp = anySatisfiedTimestamp.get();

    chunkMetadataMap
        .computeIfAbsent(measurementId, k -> new ArrayList<>())
        .add(
            buildFakeChunkMetaDataForFakeMemoryChunk(
                measurementId, satisfiedTimestamp, satisfiedTimestamp, Collections.emptyList()));
    memChunkHandleMap
        .computeIfAbsent(measurementId, k -> new ArrayList<>())
        .add(new MemChunkHandleImpl(deviceID, measurementId, new long[] {satisfiedTimestamp}));
  }

  private void getMemAlignedChunkHandleFromMemTable(
      IDeviceID deviceID,
      List<IMeasurementSchema> schemaList,
      Map<String, List<IChunkMetadata>> chunkMetadataList,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      List<List<TimeRange>> deletionList,
      boolean ignoreAllNullRows,
      Filter globalTimeFilter) {

    AlignedWritableMemChunk alignedMemChunk =
        ((AlignedWritableMemChunkGroup) memTableMap.get(deviceID)).getAlignedMemChunk();

    boolean containsMeasurement = false;
    for (IMeasurementSchema measurementSchema : schemaList) {
      if (alignedMemChunk.containsMeasurement(measurementSchema.getMeasurementName())) {
        containsMeasurement = true;
        break;
      }
    }
    if (!containsMeasurement) {
      return;
    }

    List<BitMap> bitMaps = new ArrayList<>();
    List<Integer> columnIndexList = alignedMemChunk.buildColumnIndexList(schemaList);
    long[] timestamps =
        alignedMemChunk.getAnySatisfiedTimestamp(
            deletionList, columnIndexList, bitMaps, ignoreAllNullRows, globalTimeFilter);
    if (timestamps.length == 0) {
      return;
    }

    buildAlignedMemChunkHandle(
        deviceID,
        timestamps,
        bitMaps,
        deletionList,
        schemaList,
        chunkMetadataList,
        memChunkHandleMap);
  }

  private void getMemAlignedChunkHandleFromMemTable(
      IDeviceID deviceID,
      AlignedWritableMemChunkGroup writableMemChunkGroup,
      Map<String, List<IChunkMetadata>> chunkMetadataList,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      long ttlLowerBound,
      List<Pair<ModEntry, IMemTable>> modsToMemTabled,
      boolean ignoreAllNullRows,
      Filter globalTimeFilter) {

    AlignedWritableMemChunk memChunk = writableMemChunkGroup.getAlignedMemChunk();
    List<IMeasurementSchema> schemaList = memChunk.getSchemaList();

    List<List<TimeRange>> deletionList = new ArrayList<>();
    if (modsToMemTabled != null) {
      for (IMeasurementSchema schema : schemaList) {
        deletionList.add(
            ModificationUtils.constructDeletionList(
                deviceID, schema.getMeasurementName(), this, modsToMemTabled, ttlLowerBound));
      }
    }

    List<BitMap> bitMaps = new ArrayList<>();
    List<Integer> columnIndexList = memChunk.buildColumnIndexList(schemaList);
    long[] timestamps =
        memChunk.getAnySatisfiedTimestamp(
            deletionList, columnIndexList, bitMaps, ignoreAllNullRows, globalTimeFilter);
    if (timestamps.length == 0) {
      return;
    }
    buildAlignedMemChunkHandle(
        deviceID,
        timestamps,
        bitMaps,
        deletionList,
        schemaList,
        chunkMetadataList,
        memChunkHandleMap);
  }

  private void getMemChunkHandleFromMemTable(
      IDeviceID deviceID,
      WritableMemChunkGroup writableMemChunkGroup,
      Map<String, List<IChunkMetadata>> chunkMetadataMap,
      Map<String, List<IChunkHandle>> memChunkHandleMap,
      long ttlLowerBound,
      List<Pair<ModEntry, IMemTable>> modsToMemTabled,
      boolean ignoreAllNullRows,
      Filter globalTimeFilter) {

    for (Entry<String, IWritableMemChunk> entry :
        writableMemChunkGroup.getMemChunkMap(ignoreAllNullRows).entrySet()) {

      String measurementId = entry.getKey();
      WritableMemChunk writableMemChunk = (WritableMemChunk) entry.getValue();

      List<TimeRange> deletionList = new ArrayList<>();
      if (modsToMemTabled != null) {
        deletionList =
            ModificationUtils.constructDeletionList(
                deviceID, measurementId, this, modsToMemTabled, ttlLowerBound);
      }
      Optional<Long> anySatisfiedTimestamp =
          writableMemChunk.getAnySatisfiedTimestamp(deletionList, globalTimeFilter);
      if (!anySatisfiedTimestamp.isPresent()) {
        return;
      }
      long satisfiedTimestamp = anySatisfiedTimestamp.get();
      chunkMetadataMap
          .computeIfAbsent(measurementId, k -> new ArrayList<>())
          .add(
              buildFakeChunkMetaDataForFakeMemoryChunk(
                  measurementId, satisfiedTimestamp, satisfiedTimestamp, Collections.emptyList()));
      memChunkHandleMap
          .computeIfAbsent(measurementId, k -> new ArrayList<>())
          .add(new MemChunkHandleImpl(deviceID, measurementId, new long[] {satisfiedTimestamp}));
    }
  }

  private void buildAlignedMemChunkHandle(
      IDeviceID deviceID,
      long[] timestamps,
      List<BitMap> bitMaps,
      List<List<TimeRange>> deletionList,
      List<IMeasurementSchema> schemaList,
      Map<String, List<IChunkMetadata>> chunkMetadataList,
      Map<String, List<IChunkHandle>> chunkHandleMap) {

    for (int column = 0; column < schemaList.size(); column++) {
      String measurement = schemaList.get(column).getMeasurementName();
      List<TimeRange> deletion =
          deletionList == null || deletionList.isEmpty()
              ? Collections.emptyList()
              : deletionList.get(column);

      long[] startEndTime = calculateStartEndTime(timestamps, bitMaps, column);
      chunkMetadataList
          .computeIfAbsent(measurement, k -> new ArrayList<>())
          .add(
              buildFakeChunkMetaDataForFakeMemoryChunk(
                  measurement, startEndTime[0], startEndTime[1], deletion));
      chunkHandleMap
          .computeIfAbsent(measurement, k -> new ArrayList<>())
          .add(
              new MemAlignedChunkHandleImpl(
                  deviceID, measurement, timestamps, bitMaps, column, startEndTime));
    }
  }

  private long[] calculateStartEndTime(long[] timestamps, List<BitMap> bitMaps, int column) {
    if (bitMaps.isEmpty()) {
      return new long[] {timestamps[0], timestamps[timestamps.length - 1]};
    }
    long startTime = -1, endTime = -1;
    for (int i = 0; i < timestamps.length; i++) {
      if (!bitMaps.get(i).isMarked(column)) {
        startTime = timestamps[i];
        break;
      }
    }

    for (int i = timestamps.length - 1; i >= 0; i--) {
      if (!bitMaps.get(i).isMarked(column)) {
        endTime = timestamps[i];
        break;
      }
    }
    return new long[] {startTime, endTime};
  }

  private IChunkMetadata buildFakeChunkMetaDataForFakeMemoryChunk(
      String measurement, long startTime, long endTime, List<TimeRange> deletionList) {
    TimeStatistics timeStatistics = new TimeStatistics();
    timeStatistics.setStartTime(startTime);
    timeStatistics.setEndTime(endTime);

    // ChunkMetaData for memory is only used to get time statistics, the dataType is irrelevant.
    IChunkMetadata chunkMetadata =
        new ChunkMetadata(
            measurement,
            TSDataType.UNKNOWN,
            TSEncoding.PLAIN,
            CompressionType.UNCOMPRESSED,
            0,
            timeStatistics);
    for (TimeRange timeRange : deletionList) {
      chunkMetadata.insertIntoSortedDeletions(timeRange);
    }
    return chunkMetadata;
  }

  @Override
  public long delete(ModEntry modEntry, boolean ignoreAllNullRows) {
    List<Pair<IDeviceID, IWritableMemChunkGroup>> targetDeviceList = new ArrayList<>();
    for (Entry<IDeviceID, IWritableMemChunkGroup> entry : memTableMap.entrySet()) {
      if (modEntry.affects(entry.getKey())) {
        targetDeviceList.add(new Pair<>(entry.getKey(), entry.getValue()));
      }
    }

    long pointDeleted = 0;
    for (Pair<IDeviceID, IWritableMemChunkGroup> pair : targetDeviceList) {
      // The group updates its cached estimate during the deletion pass over its TVLists.
      long memSizeBeforeDelete = pair.right.getMemSize();
      if (modEntry.affectsAll(pair.left)) {
        pointDeleted += pair.right.deleteTime(modEntry, ignoreAllNullRows);
      } else {
        pointDeleted += pair.right.delete(modEntry, ignoreAllNullRows);
      }
      if (pair.right.isEmpty(ignoreAllNullRows)) {
        memTableMap.remove(pair.left).release();
      }
      long memSizeAfterDelete = pair.right.getMemSize();
      memSize += memSizeAfterDelete - memSizeBeforeDelete;
    }
    return pointDeleted;
  }

  @Override
  public void setWriteMemoryManager(WriteMemoryManager manager) {
    arrayMemoryBlock.attachTo(manager);
    binaryMemoryBlock.attachTo(manager);
    structureMemoryBlock.attachTo(manager);
    recoveredMemoryBlock.attachTo(manager);
  }

  @Override
  public WriteMemoryBlock getArrayMemoryBlock() {
    return arrayMemoryBlock;
  }

  @Override
  public WriteMemoryBlock getBinaryMemoryBlock() {
    return binaryMemoryBlock;
  }

  @Override
  public WriteMemoryBlock getStructureMemoryBlock() {
    return structureMemoryBlock;
  }

  @Override
  public void addTVListRamCost(long cost) {
    arrayMemoryBlock.add(cost);
  }

  @Override
  public void releaseTVListRamCost(long cost) {
    arrayMemoryBlock.release(cost);
  }

  @Override
  public long getTVListsRamCost() {
    return arrayMemoryBlock.getUsedMemoryInBytes()
        + binaryMemoryBlock.getUsedMemoryInBytes()
        + structureMemoryBlock.getUsedMemoryInBytes()
        + recoveredMemoryBlock.getUsedMemoryInBytes();
  }

  @Override
  public void addTextDataSize(long textDataSize) {
    this.memSize += textDataSize;
  }

  @Override
  public void releaseTextDataSize(long textDataSize) {
    this.memSize -= textDataSize;
  }

  @Override
  public void setShouldFlush() {
    shouldFlush = true;
  }

  @Override
  public boolean shouldFlush() {
    return shouldFlush;
  }

  @Override
  public void release() {
    if (arrayMemoryBlock.isClosed()) {
      return;
    }
    for (Entry<IDeviceID, IWritableMemChunkGroup> entry : memTableMap.entrySet()) {
      entry.getValue().release();
    }
    if (residentSeriesCounter != null) {
      residentSeriesCounter.remove(this);
      residentSeriesCounter = null;
    }
    // Preserve the existing write-accounting release point. Query-held TVLists and the array
    // pool retain their existing resource ownership; this is not a measurement of heap liveness.
    arrayMemoryBlock.close();
    binaryMemoryBlock.close();
    structureMemoryBlock.close();
    recoveredMemoryBlock.close();
  }

  @Override
  public long getMaxPlanIndex() {
    return maxPlanIndex;
  }

  @Override
  public long getMinPlanIndex() {
    return minPlanIndex;
  }

  @Override
  public long getMemTableId() {
    return memTableId;
  }

  @Override
  public long getCreatedTime() {
    return createdTime;
  }

  /** Check whether updated since last get method */
  @Override
  public long getUpdateTime() {
    if (lastTotalPointsNum != totalPointsNum) {
      lastTotalPointsNum = totalPointsNum;
      updateTime = System.currentTimeMillis();
    }
    return updateTime;
  }

  @Override
  public FlushStatus getFlushStatus() {
    return flushStatus;
  }

  @Override
  public void setFlushStatus(FlushStatus flushStatus) {
    this.flushStatus = flushStatus;
  }

  /** Notice: this method is concurrent unsafe. */
  @Override
  public int serializedSize() {
    if (isSignalMemTable()) {
      return Byte.BYTES;
    }
    int size = FIXED_SERIALIZED_SIZE;
    for (Map.Entry<IDeviceID, IWritableMemChunkGroup> entry : memTableMap.entrySet()) {
      size += entry.getKey().serializedSize();
      size += Byte.BYTES;
      size += entry.getValue().serializedSize();
    }
    return size;
  }

  /** Notice: this method is concurrent unsafe. */
  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    if (isSignalMemTable()) {
      WALWriteUtils.write(isSignalMemTable(), buffer);
      return;
    }
    // marker for multi-tvlist mem chunk
    WALWriteUtils.write((byte) -1, buffer);
    buffer.putInt(seriesNumber);
    buffer.putLong(memSize);
    buffer.putLong(getTVListsRamCost());
    buffer.putLong(totalPointsNum);
    buffer.putLong(totalPointsNumThreshold);
    buffer.putLong(maxPlanIndex);
    buffer.putLong(minPlanIndex);

    buffer.putInt(memTableMap.size());
    for (Map.Entry<IDeviceID, IWritableMemChunkGroup> entry : memTableMap.entrySet()) {
      try {
        entry.getKey().serialize(buffer);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      IWritableMemChunkGroup memChunkGroup = entry.getValue();
      WALWriteUtils.write(memChunkGroup instanceof AlignedWritableMemChunkGroup, buffer);
      memChunkGroup.serializeToWAL(buffer);
    }
  }

  protected void deserialize(DataInputStream stream, boolean multiTvListInMemChunk)
      throws IOException {
    seriesNumber = stream.readInt();
    memSize = stream.readLong();
    recoveredMemoryBlock.add(stream.readLong());
    totalPointsNum = stream.readLong();
    totalPointsNumThreshold = stream.readLong();
    maxPlanIndex = stream.readLong();
    minPlanIndex = stream.readLong();

    int memTableMapSize = stream.readInt();
    for (int i = 0; i < memTableMapSize; ++i) {
      IDeviceID deviceID = Deserializer.DEFAULT_DESERIALIZER.deserializeFrom(stream);
      boolean isAligned = ReadWriteIOUtils.readBool(stream);
      IWritableMemChunkGroup memChunkGroup;
      if (multiTvListInMemChunk) {
        if (isAligned) {
          memChunkGroup = AlignedWritableMemChunkGroup.deserialize(stream);
        } else {
          memChunkGroup = WritableMemChunkGroup.deserialize(stream);
        }
      } else {
        if (isAligned) {
          memChunkGroup = AlignedWritableMemChunkGroup.deserializeSingleTVListMemChunks(stream);
        } else {
          memChunkGroup = WritableMemChunkGroup.deserializeSingleTVListMemChunks(stream);
        }
      }
      memTableMap.put(deviceID, memChunkGroup);
    }
  }

  public void deserializeFromOldMemTableSnapshot(
      DataInputStream stream, boolean multiTvListInMemChunk) throws IOException {
    seriesNumber = stream.readInt();
    memSize = stream.readLong();
    recoveredMemoryBlock.add(stream.readLong());
    totalPointsNum = stream.readLong();
    totalPointsNumThreshold = stream.readLong();
    maxPlanIndex = stream.readLong();
    minPlanIndex = stream.readLong();

    int memTableMapSize = stream.readInt();
    for (int i = 0; i < memTableMapSize; ++i) {
      PartialPath devicePath;
      try {
        devicePath =
            DataNodeDevicePathCache.getInstance()
                .getPartialPath(ReadWriteIOUtils.readString(stream));
      } catch (IllegalPathException e) {
        throw new IllegalArgumentException(
            StorageEngineMessages.CANNOT_DESERIALIZE_OLD_MEMTABLE_SNAPSHOT, e);
      }
      IDeviceID deviceID = deviceIDFactory.getDeviceID(devicePath);
      boolean isAligned = ReadWriteIOUtils.readBool(stream);
      IWritableMemChunkGroup memChunkGroup;
      if (multiTvListInMemChunk) {
        if (isAligned) {
          memChunkGroup = AlignedWritableMemChunkGroup.deserialize(stream);
        } else {
          memChunkGroup = WritableMemChunkGroup.deserialize(stream);
        }
      } else {
        if (isAligned) {
          memChunkGroup = AlignedWritableMemChunkGroup.deserializeSingleTVListMemChunks(stream);
        } else {
          memChunkGroup = WritableMemChunkGroup.deserializeSingleTVListMemChunks(stream);
        }
      }
      memTableMap.put(deviceID, memChunkGroup);
    }
  }

  @Override
  public Map<IDeviceID, Long> getMaxTime(boolean ignoreAllNullRows) {
    Map<IDeviceID, Long> latestTimeForEachDevice = new HashMap<>();
    for (Entry<IDeviceID, IWritableMemChunkGroup> entry : memTableMap.entrySet()) {
      if (entry.getValue().count(ignoreAllNullRows) > 0
          && !entry.getValue().isEmpty(ignoreAllNullRows)) {
        latestTimeForEachDevice.put(entry.getKey(), entry.getValue().getMaxTime(ignoreAllNullRows));
      }
    }
    return latestTimeForEachDevice;
  }

  public static class Factory {

    private Factory() {
      // Empty constructor
    }

    public static IMemTable create(DataInputStream stream) throws IOException {
      byte marker = ReadWriteIOUtils.readByte(stream);
      boolean isSignal = marker == 1;
      IMemTable memTable;
      if (isSignal) {
        memTable = new NotifyFlushMemTable();
      } else {
        // database will be updated when deserialize
        PrimitiveMemTable primitiveMemTable = new PrimitiveMemTable();
        primitiveMemTable.deserialize(stream, marker == -1);
        memTable = primitiveMemTable;
      }
      return memTable;
    }

    public static IMemTable createFromOldMemTableSnapshot(DataInputStream stream)
        throws IOException {
      byte marker = ReadWriteIOUtils.readByte(stream);
      boolean isSignal = marker == 1;
      IMemTable memTable;
      if (isSignal) {
        memTable = new NotifyFlushMemTable();
      } else {
        // database will be updated when deserialize
        PrimitiveMemTable primitiveMemTable = new PrimitiveMemTable();
        primitiveMemTable.deserializeFromOldMemTableSnapshot(stream, marker == -1);
        memTable = primitiveMemTable;
      }
      return memTable;
    }
  }

  @Override
  public String getDatabase() {
    return database;
  }

  @Override
  public String getDataRegionId() {
    return dataRegionId;
  }

  @Override
  public void setDatabaseAndDataRegionId(String database, String dataRegionId) {
    this.database = database;
    this.dataRegionId = dataRegionId;
    if (encryptParameter == null || !encryptParameter.isTdePageAead()) {
      setEncryptParameter(EncryptDBUtils.getSecondEncryptParamFromDatabase(database));
    }
  }

  @Override
  public EncryptParameter getEncryptParameter() {
    return encryptParameter;
  }

  @Override
  public void setEncryptParameter(EncryptParameter encryptParameter) {
    this.encryptParameter = encryptParameter;
    for (IWritableMemChunkGroup memChunkGroup : memTableMap.values()) {
      memChunkGroup.setEncryptParameter(encryptParameter);
    }
  }

  @Override
  public void checkDataType(InsertNode node) throws DataTypeInconsistentException {
    node.checkDataType(this);
  }

  public IWritableMemChunkGroup getWritableMemChunkGroup(IDeviceID deviceID) {
    return memTableMap.get(deviceID);
  }
}
