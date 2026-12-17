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
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.file.SystemFileFactory;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionInfo;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionTest;
import org.apache.iotdb.db.storageengine.dataregion.modification.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;
import org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.commons.io.FileUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static junit.framework.TestCase.assertTrue;
import static org.apache.iotdb.db.storageengine.dataregion.DataRegionTest.buildInsertRowNodeByTSRecord;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_OBJECT_REF;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

@SuppressWarnings("OptionalGetWithoutIsPresent")
public class TsFileProcessorTest {

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  private TsFileProcessor processor;
  private final String database = "root.vehicle";
  private DataRegionInfo databaseInfo;
  private final String filePath = TestConstant.getTestTsFilePath("root.vehicle", 0, 0, 0);
  private final String deviceId = "root.vehicle.d0";
  private final String measurementId = "s0";
  private final TSDataType dataType = TSDataType.INT32;
  private final TSEncoding encoding = TSEncoding.RLE;
  private final Map<String, String> props = Collections.emptyMap();
  private QueryContext context;
  private final String systemDir = TestConstant.OUTPUT_DATA_DIR.concat("info");
  private long defaultTargetChunkPointNum;
  private long defaultTargetChunkSize;
  private static final Logger logger = LoggerFactory.getLogger(TsFileProcessorTest.class);

  public TsFileProcessorTest() {}

  @Before
  public void setUp() throws DataRegionException {
    File file = new File(filePath);
    if (!file.getParentFile().exists()) {
      Assert.assertTrue(file.getParentFile().mkdirs());
    }
    defaultTargetChunkPointNum = config.getTargetChunkPointNum();
    defaultTargetChunkSize = config.getTargetChunkSize();
    EnvironmentUtils.envSetUp();
    databaseInfo = new DataRegionInfo(new DataRegionTest.DummyDataRegion(systemDir, database));
    context = EnvironmentUtils.TEST_QUERY_CONTEXT;
  }

  @After
  public void tearDown() throws Exception {
    EnvironmentUtils.cleanEnv();
    EnvironmentUtils.cleanDir(TestConstant.OUTPUT_DATA_DIR);
    File file = new File(filePath);
    File resource = new File(filePath + ".resource");
    try {
      FileUtils.delete(file);
      if (resource.exists()) {
        FileUtils.delete(resource);
      }
    } catch (IOException ignored) {
    }
    config.setTargetChunkPointNum(defaultTargetChunkPointNum);
    config.setTargetChunkSize(defaultTargetChunkSize);
  }

  private void createProcessorForDeletionTest() throws Exception {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    processor.setTsFileProcessorInfo(new TsFileProcessorInfo(databaseInfo));
    databaseInfo.initTsFileProcessorInfo(processor);
  }

  @Test
  public void testDeletionDuringFlushCompletionIsPersisted() throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      createProcessorForDeletionTest();
      TSRecord record = new TSRecord(1, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
      MeasurementPath path = new MeasurementPath(deviceId + "." + measurementId);
      Deletion deletion = new Deletion(path, 0, Long.MIN_VALUE, Long.MAX_VALUE);
      Object flushingMemTables = processor.getFlushingMemTable();
      long monitorOwner = Thread.currentThread().getId();
      Future<?> flush = null;
      try {
        synchronized (flushingMemTables) {
          flush = processor.asyncClose();
          Assert.assertNull(processor.getWorkMemTable());
          assertEquals(1, processor.getFlushingMemTableSize());
          // Before the fix, reaching this monitor meant the flush had already scanned pending
          // deletions. Now it must acquire the monitor before scanning and releasing the memtable.
          await()
              .atMost(30, TimeUnit.SECONDS)
              .until(
                  () -> {
                    ThreadMXBean threads = ManagementFactory.getThreadMXBean();
                    for (ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds())) {
                      if (info != null
                          && info.getThreadState() == Thread.State.BLOCKED
                          && info.getLockOwnerId() == monitorOwner
                          && info.getLockInfo().getIdentityHashCode()
                              == System.identityHashCode(flushingMemTables)) {
                        return true;
                      }
                    }
                    return false;
                  });
          processor.deleteDataInMemory(deletion, Collections.singleton(new PartialPath(deviceId)));
        }
      } finally {
        if (flush != null) {
          flush.get(30, TimeUnit.SECONDS);
        }
      }
      assertEquals(0, processor.getFlushingMemTableSize());
      try (ModificationFile mods = ModificationFile.getNormalMods(processor.getTsFileResource())) {
        assertEquals(Collections.singletonList(deletion), new ArrayList<>(mods.getModifications()));
      }
    } finally {
      try {
        if (processor != null) {
          processor.syncClose();
        }
      } finally {
        config.setWalMode(originalWalMode);
      }
    }
  }

  @Test
  public void testTreeDeletionWALWithoutWorkingMemTable() throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      createProcessorForDeletionTest();
      WALNode walNode =
          (WALNode)
              WALManager.getInstance()
                  .applyForWALNode(WALManager.getApplicantUniqueId(database, true));

      Assert.assertNull(processor.getWorkMemTable());
      logDeletionForTest(1);

      TSRecord record = new TSRecord(1, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
      long memTableId = processor.getWorkMemTable().getMemTableId();
      logDeletionForTest(2);

      processor.asyncClose().get(30, TimeUnit.SECONDS);
      Assert.assertNull(processor.getWorkMemTable());
      assertEquals(0, processor.getFlushingMemTableSize());
      walNode.rollWALFile();

      List<Long> memTableIds = new ArrayList<>();
      List<Long> searchIndexes = new ArrayList<>();
      File[] walFiles = WALFileUtils.listAllWALFiles(walNode.getLogDirectory());
      Assert.assertNotNull(walFiles);
      WALFileUtils.ascSortByVersionId(walFiles);
      for (File walFile : walFiles) {
        try (WALReader reader = new WALReader(walFile)) {
          while (reader.hasNext()) {
            WALEntry entry = reader.next();
            if (entry.getValue() instanceof DeleteDataNode) {
              DeleteDataNode deletion = (DeleteDataNode) entry.getValue();
              assertEquals(Long.MIN_VALUE, deletion.getDeleteStartTime());
              assertEquals(Long.MAX_VALUE, deletion.getDeleteEndTime());
              assertEquals(
                  Collections.singletonList(new MeasurementPath(deviceId + "." + measurementId)),
                  deletion.getPathList());
              memTableIds.add(entry.getMemTableId());
              searchIndexes.add(deletion.getSearchIndex());
            }
          }
        }
      }
      assertEquals(
          Arrays.asList((long) TsFileProcessor.MEMTABLE_NOT_EXIST, memTableId), memTableIds);
      assertEquals(Arrays.asList(1L, 2L), searchIndexes);
    } finally {
      try {
        if (processor != null) {
          processor.syncClose();
        }
      } finally {
        config.setWalMode(originalWalMode);
      }
    }
  }

  private void logDeletionForTest(long searchIndex) throws Exception {
    DeleteDataNode deletion =
        new DeleteDataNode(
            new PlanNodeId(""),
            Collections.singletonList(new MeasurementPath(deviceId + "." + measurementId)),
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    deletion.setSearchIndex(searchIndex);
    WALFlushListener listener = processor.logDeleteDataNodeInWAL(deletion);
    assertEquals(WALFlushListener.Status.SUCCESS, listener.waitForResult());
  }

  @Test
  public void testWriteAndFlush()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    logger.info("testWriteAndFlush begin..");
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    MeasurementPath fullPath =
        new MeasurementPath(
            deviceId,
            measurementId,
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);

    TsFileResource tsFileResource = tsfileResourcesForQuery.get(0);
    assertFalse(tsFileResource.getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsFileResource.getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(num, timeValuePair.getValue().getInt());
      }
    }

    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    assertEquals(1, tsfileResourcesForQuery.get(0).getChunkMetadataList(fullPath).size());
    closeProcessorByFullFlush();

    try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath);
        TsFileReader readTsFile = new TsFileReader(reader)) {
      QueryExpression queryExpression =
          QueryExpression.create(
              Collections.singletonList(new Path(deviceId, measurementId, false)), null);
      QueryDataSet queryDataSet = readTsFile.query(queryExpression);
      int num = 1;
      while (queryDataSet.hasNext()) {
        RowRecord rowRecord = queryDataSet.next();
        assertEquals(num, rowRecord.getTimestamp());
        assertEquals(num, rowRecord.getFields().get(0).getIntV());
        num++;
      }
      assertEquals(101, num);
    }
  }

  @Test
  public void testFlushMultiChunks()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    config.setTargetChunkPointNum(40);
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    MeasurementPath fullPath =
        new MeasurementPath(
            new PartialPath(deviceId, measurementId),
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    }

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);

    TsFileResource tsFileResource = tsfileResourcesForQuery.get(0);
    assertFalse(tsFileResource.getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsFileResource.getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(num, timeValuePair.getValue().getInt());
      }
    }

    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    assertEquals(3, tsfileResourcesForQuery.get(0).getChunkMetadataList(fullPath).size());
    closeProcessorByFullFlush();

    try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath);
        TsFileReader readTsFile = new TsFileReader(reader)) {
      QueryExpression queryExpression =
          QueryExpression.create(
              Collections.singletonList(new Path(deviceId, measurementId, false)), null);
      QueryDataSet queryDataSet = readTsFile.query(queryExpression);
      int num = 1;
      while (queryDataSet.hasNext()) {
        RowRecord rowRecord = queryDataSet.next();
        assertEquals(num, rowRecord.getTimestamp());
        assertEquals(num, rowRecord.getFields().get(0).getIntV());
        num++;
      }
      assertEquals(101, num);
    }
  }

  @Test
  public void testFlushMultiBinaryChunks()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    config.setTargetChunkSize(1536L);
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    MeasurementPath fullPath =
        new MeasurementPath(
            new PlainDeviceID(deviceId),
            measurementId,
            new MeasurementSchema(
                measurementId,
                TSDataType.TEXT,
                TSEncoding.PLAIN,
                CompressionType.UNCOMPRESSED,
                props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    }

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);

    TsFileResource tsFileResource = tsfileResourcesForQuery.get(0);
    assertFalse(tsFileResource.getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsFileResource.getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(String.valueOf(num), timeValuePair.getValue().getStringValue());
      }
    }

    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    assertEquals(3, tsfileResourcesForQuery.get(0).getChunkMetadataList(fullPath).size());
    closeProcessorByFullFlush();

    try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath);
        TsFileReader readTsFile = new TsFileReader(reader)) {
      QueryExpression queryExpression =
          QueryExpression.create(
              Collections.singletonList(new Path(deviceId, measurementId, false)), null);
      QueryDataSet queryDataSet = readTsFile.query(queryExpression);
      int num = 1;
      while (queryDataSet.hasNext()) {
        RowRecord rowRecord = queryDataSet.next();
        assertEquals(num, rowRecord.getTimestamp());
        assertEquals(String.valueOf(num), rowRecord.getFields().get(0).getStringValue());
        num++;
      }
      assertEquals(101, num);
    }
  }

  @Test
  public void testFlushMultiAlignedChunks()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    config.setTargetChunkPointNum(40);
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    AlignedPath fullPath =
        new AlignedPath(
            deviceId,
            Collections.singletonList(measurementId),
            Collections.singletonList(
                new MeasurementSchema(
                    measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props)));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.setAligned(true);
      processor.insert(rowNode, new long[5]);
    }

    // add another point time = 1, value = 1
    TSRecord record = new TSRecord(1, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
    rowNode.setAligned(true);
    processor.insert(rowNode, new long[5]);

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);

    TsFileResource tsFileResource = tsfileResourcesForQuery.get(0);
    assertFalse(tsFileResource.getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsFileResource.getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(num, timeValuePair.getValue().getVector()[0].getInt());
      }
    }

    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    assertEquals(3, tsfileResourcesForQuery.get(0).getChunkMetadataList(fullPath).size());
    closeProcessorByFullFlush();

    try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath);
        TsFileReader readTsFile = new TsFileReader(reader)) {
      QueryExpression queryExpression =
          QueryExpression.create(
              Collections.singletonList(new Path(deviceId, measurementId, false)), null);
      QueryDataSet queryDataSet = readTsFile.query(queryExpression);
      int num = 1;
      while (queryDataSet.hasNext()) {
        RowRecord rowRecord = queryDataSet.next();
        assertEquals(num, rowRecord.getTimestamp());
        assertEquals(num, rowRecord.getFields().get(0).getIntV());
        num++;
      }
      assertEquals(101, num);
    }
  }

  @Test
  public void testFlushMultiAlignedBinaryChunks()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    config.setTargetChunkSize(1536L);
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    PartialPath fullPath =
        new AlignedPath(
            deviceId,
            Collections.singletonList(measurementId),
            Collections.singletonList(
                new MeasurementSchema(
                    measurementId,
                    TSDataType.TEXT,
                    encoding,
                    CompressionType.UNCOMPRESSED,
                    props)));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, measurementId, String.valueOf(i)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.setAligned(true);
      processor.insert(rowNode, new long[5]);
    }
    // add another point time = 1, value = "1"
    TSRecord record = new TSRecord(1, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, measurementId, "1"));
    InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
    rowNode.setAligned(true);
    processor.insert(rowNode, new long[5]);

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);

    TsFileResource tsFileResource = tsfileResourcesForQuery.get(0);
    assertFalse(tsFileResource.getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsFileResource.getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(String.valueOf(num), timeValuePair.getValue().getVector()[0].getStringValue());
      }
    }

    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    assertEquals(3, tsfileResourcesForQuery.get(0).getChunkMetadataList(fullPath).size());
    closeProcessorByFullFlush();

    try (TsFileSequenceReader reader = new TsFileSequenceReader(filePath);
        TsFileReader readTsFile = new TsFileReader(reader)) {
      QueryExpression queryExpression =
          QueryExpression.create(
              Collections.singletonList(new Path(deviceId, measurementId, false)), null);
      QueryDataSet queryDataSet = readTsFile.query(queryExpression);
      int num = 1;
      while (queryDataSet.hasNext()) {
        RowRecord rowRecord = queryDataSet.next();
        assertEquals(num, rowRecord.getTimestamp());
        assertEquals(String.valueOf(num), rowRecord.getFields().get(0).getStringValue());
        num++;
      }
      assertEquals(101, num);
    }
  }

  @Test
  public void testWriteAndRestoreMetadata()
      throws IOException,
          WriteProcessException,
          MetadataException,
          ExecutionException,
          InterruptedException {
    logger.info("testWriteAndRestoreMetadata begin..");
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    MeasurementPath fullPath =
        new MeasurementPath(
            deviceId,
            measurementId,
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertFalse(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    int num = 1;
    List<ReadOnlyMemChunk> memChunks = tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(num, timeValuePair.getValue().getInt());
      }
    }
    logger.info("syncFlush..");
    // flush synchronously
    processor.syncFlush();

    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());

    RestorableTsFileIOWriter tsFileIOWriter = processor.getWriter();
    Map<IDeviceID, List<ChunkMetadata>> chunkMetaDataListInChunkGroups =
        tsFileIOWriter.getDeviceChunkMetadataMap();
    RestorableTsFileIOWriter restorableTsFileIOWriter =
        new RestorableTsFileIOWriter(SystemFileFactory.INSTANCE.getFile(filePath));
    Map<IDeviceID, List<ChunkMetadata>> restoredChunkMetaDataListInChunkGroups =
        restorableTsFileIOWriter.getDeviceChunkMetadataMap();
    assertEquals(
        chunkMetaDataListInChunkGroups.size(), restoredChunkMetaDataListInChunkGroups.size());
    for (Map.Entry<IDeviceID, List<ChunkMetadata>> entry1 :
        chunkMetaDataListInChunkGroups.entrySet()) {
      for (Map.Entry<IDeviceID, List<ChunkMetadata>> entry2 :
          restoredChunkMetaDataListInChunkGroups.entrySet()) {
        assertEquals(entry1.getKey(), entry2.getKey());
        assertEquals(entry1.getValue().size(), entry2.getValue().size());
        for (int i = 0; i < entry1.getValue().size(); i++) {
          ChunkMetadata chunkMetaData = entry1.getValue().get(i);
          chunkMetaData.setVersion(0);
          ChunkMetadata chunkMetadataRestore = entry2.getValue().get(i);
          chunkMetadataRestore.setVersion(0);
        }
      }
    }
    restorableTsFileIOWriter.close();
    closeProcessorByFullFlush();
    assertTrue(processor.getTsFileResource().isClosed());
    // we need to close the tsfile writer first and then reopen it.
  }

  @Test
  public void alignedTvListRamCostTest()
      throws MetadataException, WriteProcessException, IOException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    // Test Tablet
    processor.insertTablet(genInsertTableNode(0, true), 0, 10, new TSStatus[10]);
    IMemTable memTable = processor.getWorkMemTable();
    Assert.assertEquals(1776704, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(100, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(1776704, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(200, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(1776704, memTable.getTVListsRamCost());
    Assert.assertEquals(90000, memTable.getTotalPointsNum());
    Assert.assertEquals(720360, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }
    Assert.assertEquals(1778320, memTable.getTVListsRamCost());
    Assert.assertEquals(90100, memTable.getTotalPointsNum());
    Assert.assertEquals(721560, memTable.memSize());
  }

  @Test
  public void alignedTabletKeepsFailedStatusesAndCountsWrittenRows()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    final int rowCount = PrimitiveArrayManager.ARRAY_SIZE + 2;

    final TsFileProcessor expectedProcessor = newTestProcessor(filePath + ".expected");
    final TSStatus[] expectedResults = new TSStatus[rowCount];
    Arrays.fill(expectedResults, RpcUtils.SUCCESS_STATUS);
    expectedProcessor.insertTablet(
        genSingleMeasurementTablet(rowCount, true), 0, rowCount - 1, expectedResults);

    final TsFileProcessor actualProcessor = newTestProcessor(filePath + ".actual");
    final TSStatus[] actualResults = new TSStatus[rowCount];
    Arrays.fill(actualResults, RpcUtils.SUCCESS_STATUS);
    final int failedIndex = rowCount - 2;
    actualResults[failedIndex] = RpcUtils.getStatus(TSStatusCode.OUT_OF_TTL, "failed row");
    actualProcessor.insertTablet(
        genSingleMeasurementTablet(rowCount, true), 0, rowCount - 1, actualResults);

    Assert.assertEquals(
        expectedProcessor.getWorkMemTable().getTVListsRamCost(),
        actualProcessor.getWorkMemTable().getTVListsRamCost());
    Assert.assertEquals(
        TSStatusCode.OUT_OF_TTL.getStatusCode(), actualResults[failedIndex].getCode());
  }

  @Test
  public void alignedTvListRamCostTest2()
      throws MetadataException, WriteProcessException, IOException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    // Test Tablet
    processor.insertTablet(genInsertTableNode(0, true), 0, 10, new TSStatus[10]);
    IMemTable memTable = processor.getWorkMemTable();
    Assert.assertEquals(1776704, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNodeFors3000ToS6000(0, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(4176744, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(100, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(4176744, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNodeFors3000ToS6000(100, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(4176744, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(200, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(4176744, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNodeFors3000ToS6000(200, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(4176744, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(300, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(5977296, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNodeFors3000ToS6000(300, true), 0, 10, new TSStatus[10]);
    Assert.assertEquals(7729296, memTable.getTVListsRamCost());

    Assert.assertEquals(240000, memTable.getTotalPointsNum());
    Assert.assertEquals(1920960, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }
    Assert.assertEquals(7730912, memTable.getTVListsRamCost());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, "s1", String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }
    Assert.assertEquals(7732528, memTable.getTVListsRamCost());
    Assert.assertEquals(240200, memTable.getTotalPointsNum());
    Assert.assertEquals(1923360, memTable.memSize());
  }

  // Bitmap accounting follows the blocks that actually contain nulls, including a new column.
  @Test
  public void alignedBitmapMemoryAccountingMatchesActualAllocations()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);

    int denseRowCount = PrimitiveArrayManager.ARRAY_SIZE * 2 + 1;
    InsertTabletNode denseTablet = genAlignedTablet(new String[] {"s0", "s1"}, denseRowCount, 0);
    processor.insertTablet(denseTablet, 0, denseRowCount, new TSStatus[denseRowCount]);

    AlignedWritableMemChunk alignedMemChunk = getAlignedMemChunk(denseTablet.getDeviceID());
    Assert.assertNull(alignedMemChunk.getWorkingTVList().getBitMaps());
    assertAlignedTvListRamCostMatchesActual(denseTablet.getDeviceID());

    InsertTabletNode nullTablet = genAlignedTablet(new String[] {"s0", "s1"}, 2, denseRowCount);
    BitMap secondColumnNulls = new BitMap(2);
    secondColumnNulls.markAll();
    nullTablet.setBitMaps(new BitMap[] {null, secondColumnNulls});
    processor.insertTablet(nullTablet, 0, 2, new TSStatus[2]);

    List<BitMap> secondColumnBitMaps = alignedMemChunk.getWorkingTVList().getBitMaps().get(1);
    Assert.assertNull(secondColumnBitMaps.get(0));
    Assert.assertNull(secondColumnBitMaps.get(1));
    Assert.assertNotNull(secondColumnBitMaps.get(2));
    assertAlignedTvListRamCostMatchesActual(denseTablet.getDeviceID());

    TSRecord extendedColumnRecord = new TSRecord(denseRowCount + 2L, deviceId);
    extendedColumnRecord.addTuple(DataPoint.getDataPoint(TSDataType.INT32, "s2", "1"));
    InsertRowNode extendedColumnRow = buildInsertRowNodeByTSRecord(extendedColumnRecord);
    extendedColumnRow.setAligned(true);
    processor.insert(extendedColumnRow, new long[4]);

    int extendedColumnIndex = alignedMemChunk.getWorkingTVList().getBitMaps().size() - 1;
    List<BitMap> extendedColumnBitMaps =
        alignedMemChunk.getWorkingTVList().getBitMaps().get(extendedColumnIndex);
    Assert.assertNull(extendedColumnBitMaps.get(0));
    Assert.assertNull(extendedColumnBitMaps.get(1));
    Assert.assertNotNull(extendedColumnBitMaps.get(2));
    assertAlignedTvListRamCostMatchesActual(denseTablet.getDeviceID());
  }

  // Measurement mapping and the target block determine which primitive arrays are charged.
  @Test
  public void alignedWriteMemCostUsesMeasurementMapping() {
    AlignedWritableMemChunk memChunk =
        new AlignedWritableMemChunk(
            Arrays.asList(
                new MeasurementSchema("s0", TSDataType.INT64),
                new MeasurementSchema("s1", TSDataType.INT32)));
    memChunk.putAlignedRow(0, new Object[] {1L, null});

    long estimatedMemCost =
        memChunk.alignedWriteRowMemCost(
            new String[] {"s1", "s0"},
            new TSDataType[] {TSDataType.INT32, TSDataType.INT64},
            new Object[] {1, 1L},
            0);

    Assert.assertEquals(
        AlignedTVList.valueListArrayMemCost(TSDataType.INT32) - NUM_BYTES_OBJECT_REF,
        estimatedMemCost);

    InsertRowNode reorderedRow = new InsertRowNode(new PlanNodeId(""));
    reorderedRow.setMeasurements(new String[] {"s1", "s0"});
    reorderedRow.setDataTypes(new TSDataType[] {TSDataType.INT32, TSDataType.INT64});
    reorderedRow.setValues(new Object[] {1, 1L});
    int rowsInSameBlock = 2;
    Assert.assertEquals(
        AlignedTVList.valueListArrayMemCost(TSDataType.INT32) - NUM_BYTES_OBJECT_REF,
        memChunk.alignedWriteRowsMemCost(Collections.nCopies(rowsInSameBlock, reorderedRow)));

    int remainingRowsInBlock = PrimitiveArrayManager.ARRAY_SIZE - 1;
    memChunk.putAlignedTablet(
        new long[remainingRowsInBlock],
        new Object[] {new long[remainingRowsInBlock], null},
        null,
        0,
        remainingRowsInBlock);
    Assert.assertEquals(
        memChunk.getWorkingTVList().alignedTvListArrayMemCost(),
        memChunk.alignedWriteArrayMemCost(
            new String[] {"s1", "s0"},
            new TSDataType[] {TSDataType.INT32, TSDataType.INT64},
            new Object[] {new int[1], new long[1]},
            0,
            1));

    int rowsAcrossTwoBlocks = PrimitiveArrayManager.ARRAY_SIZE + 1;
    Assert.assertEquals(
        2 * memChunk.getWorkingTVList().alignedTvListArrayMemCost(),
        memChunk.alignedWriteRowsMemCost(Collections.nCopies(rowsAcrossTwoBlocks, reorderedRow)));
  }

  // The incremental estimator must retain new-column state when row schemas change at a block
  // boundary, while an all-null occurrence must not materialize the new column in the old block.
  @Test
  public void alignedWriteRowsMemCostHandlesChangingMeasurementOrders() {
    AlignedWritableMemChunk memChunk =
        new AlignedWritableMemChunk(
            Arrays.asList(
                new MeasurementSchema("s0", TSDataType.INT64),
                new MeasurementSchema("s1", TSDataType.INT32)));
    int existingRows = PrimitiveArrayManager.ARRAY_SIZE - 1;
    memChunk.putAlignedTablet(
        new long[existingRows],
        new Object[] {new long[existingRows], new int[existingRows]},
        null,
        0,
        existingRows);

    InsertRowNode firstRow = new InsertRowNode(new PlanNodeId(""));
    firstRow.setMeasurements(new String[] {"s1", "s0", "s2"});
    firstRow.setDataTypes(new TSDataType[] {TSDataType.INT32, TSDataType.INT64, TSDataType.DOUBLE});
    firstRow.setValues(new Object[] {1, 1L, null});

    InsertRowNode secondRow = new InsertRowNode(new PlanNodeId(""));
    secondRow.setMeasurements(new String[] {"s2", "s0", "s1"});
    secondRow.setDataTypes(
        new TSDataType[] {TSDataType.DOUBLE, TSDataType.INT64, TSDataType.INT32});
    secondRow.setValues(new Object[] {2D, 2L, 2});

    InsertRowNode thirdRow = new InsertRowNode(new PlanNodeId(""));
    thirdRow.setMeasurements(new String[] {"s2", "s0", "s1"});
    thirdRow.setDataTypes(new TSDataType[] {TSDataType.DOUBLE, TSDataType.INT64, TSDataType.INT32});
    thirdRow.setValues(new Object[] {3D, 3L, 3});

    List<InsertRowNode> rows = Arrays.asList(firstRow, secondRow, thirdRow);
    long denseArrayMemCost =
        memChunk.alignedWriteArrayMemCost(
            secondRow.getMeasurements(),
            secondRow.getDataTypes(),
            new Object[] {new double[3], new long[3], new int[3]},
            0,
            3);
    long expectedMemCost =
        denseArrayMemCost
            - AlignedTVList.valueListArrayMemCost(TSDataType.DOUBLE)
            + NUM_BYTES_OBJECT_REF;

    Assert.assertEquals(expectedMemCost, memChunk.alignedWriteRowsMemCost(rows));
  }

  @Test
  public void nonAlignedTvListRamCostTest()
      throws MetadataException, WriteProcessException, IOException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    // Test tablet
    processor.insertTablet(genInsertTableNode(0, false), 0, 10, new TSStatus[10]);
    IMemTable memTable = processor.getWorkMemTable();
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(100, false), 0, 10, new TSStatus[10]);
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    processor.insertTablet(genInsertTableNode(200, false), 0, 10, new TSStatus[10]);
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    Assert.assertEquals(90000, memTable.getTotalPointsNum());
    Assert.assertEquals(1440000, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }
    Assert.assertEquals(3193616, memTable.getTVListsRamCost());
    Assert.assertEquals(90100, memTable.getTotalPointsNum());
    Assert.assertEquals(1441200, memTable.memSize());
  }

  @Test
  public void testRamCostInsertSameNonAlignedDataBy2Ways()
      throws MetadataException, WriteProcessException, IOException {
    TsFileProcessor processor1 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo1 = new TsFileProcessorInfo(databaseInfo);
    processor1.setTsFileProcessorInfo(tsFileProcessorInfo1);
    this.databaseInfo.initTsFileProcessorInfo(processor1);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor1);
    // insert 100 rows by insertRow
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor1.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }
    IMemTable memTable1 = processor1.getWorkMemTable();

    TsFileProcessor processor2 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo2 = new TsFileProcessorInfo(databaseInfo);
    processor2.setTsFileProcessorInfo(tsFileProcessorInfo2);
    this.databaseInfo.initTsFileProcessorInfo(processor2);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor2);
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    // insert 100 rows by insertRows
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      insertRowsNode.addOneInsertRowNode(buildInsertRowNodeByTSRecord(record), i - 1);
    }
    processor2.insert(insertRowsNode, new long[4]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // insert more rows by insertRow
    TSRecord record = new TSRecord(101, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode1 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode1, new long[4]);
    record = new TSRecord(101, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode2 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode2, new long[4]);
    record = new TSRecord(102, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode3 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode3, new long[4]);
    record = new TSRecord(102, "root.vehicle.d2");
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode4 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode4, new long[4]);

    // insert more rows by insertRows
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    insertRowsNode.addOneInsertRowNode(insertRowNode2, 1);
    insertRowsNode.addOneInsertRowNode(insertRowNode3, 2);
    insertRowsNode.addOneInsertRowNode(insertRowNode4, 3);
    processor2.insert(insertRowsNode, new long[4]);

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // Insert rows with all column null
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowNode1.setDataTypes(new TSDataType[1]);
    insertRowNode1.setMeasurements(new String[1]);
    insertRowNode1.setValues(new String[1]);
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    processor2.insert(insertRowsNode, new long[4]);

    processor1.insert(insertRowNode1, new long[4]);
    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());
  }

  @Test
  public void testRamCostInsertSameAlignedDataBy2Ways()
      throws MetadataException, WriteProcessException, IOException {
    TsFileProcessor processor1 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo1 = new TsFileProcessorInfo(databaseInfo);
    processor1.setTsFileProcessorInfo(tsFileProcessorInfo1);
    this.databaseInfo.initTsFileProcessorInfo(processor1);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor1);
    // insert 100 rows by insertRow
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      processor1.insert(node, new long[4]);
    }
    IMemTable memTable1 = processor1.getWorkMemTable();

    TsFileProcessor processor2 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo2 = new TsFileProcessorInfo(databaseInfo);
    processor2.setTsFileProcessorInfo(tsFileProcessorInfo2);
    this.databaseInfo.initTsFileProcessorInfo(processor2);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor2);
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.setAligned(true);
    // insert 100 rows by insertRows
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insert(insertRowsNode, new long[4]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // insert more rows by insertRow
    TSRecord record = new TSRecord(101, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode1 = buildInsertRowNodeByTSRecord(record);
    insertRowNode1.setAligned(true);
    processor1.insert(insertRowNode1, new long[4]);
    record = new TSRecord(101, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode2 = buildInsertRowNodeByTSRecord(record);
    insertRowNode2.setAligned(true);
    processor1.insert(insertRowNode2, new long[4]);
    record = new TSRecord(102, deviceId);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode3 = buildInsertRowNodeByTSRecord(record);
    insertRowNode3.setAligned(true);
    processor1.insert(insertRowNode3, new long[4]);
    record = new TSRecord(102, "root.vehicle.d2");
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode4 = buildInsertRowNodeByTSRecord(record);
    insertRowNode4.setAligned(true);
    processor1.insert(insertRowNode4, new long[4]);

    // insert more rows by insertRows
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.setAligned(true);
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    insertRowsNode.addOneInsertRowNode(insertRowNode2, 1);
    insertRowsNode.addOneInsertRowNode(insertRowNode3, 2);
    insertRowsNode.addOneInsertRowNode(insertRowNode4, 3);
    processor2.insert(insertRowsNode, new long[4]);

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // Insert rows with all column null
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowNode1.setDataTypes(new TSDataType[1]);
    insertRowNode1.setMeasurements(new String[1]);
    insertRowNode1.setValues(new String[1]);
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    insertRowsNode.setAligned(true);
    processor2.insert(insertRowsNode, new long[4]);

    processor1.insert(insertRowNode1, new long[4]);
    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());
  }

  @Test
  public void testRamCostInsertSameDataBy2Ways()
      throws MetadataException, WriteProcessException, IOException {
    TsFileProcessor processor1 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo1 = new TsFileProcessorInfo(databaseInfo);
    processor1.setTsFileProcessorInfo(tsFileProcessorInfo1);
    this.databaseInfo.initTsFileProcessorInfo(processor1);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor1);
    // insert 100 rows (50 aligned, 50 non-aligned) by insertRow
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, i <= 50 ? deviceId : "root.vehicle.d2");
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      if (i <= 50) {
        node.setAligned(true);
      }
      processor1.insert(node, new long[4]);
    }
    IMemTable memTable1 = processor1.getWorkMemTable();

    TsFileProcessor processor2 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo2 = new TsFileProcessorInfo(databaseInfo);
    processor2.setTsFileProcessorInfo(tsFileProcessorInfo2);
    this.databaseInfo.initTsFileProcessorInfo(processor2);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor2);
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.setAligned(true);
    // insert 100 rows (50 aligned, 50 non-aligned) by insertRows
    insertRowsNode.setMixingAlignment(true);
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, i <= 50 ? deviceId : "root.vehicle.d2");
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      if (i <= 50) {
        node.setAligned(true);
      }
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insert(insertRowsNode, new long[4]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());
  }

  @Test
  public void testRamCostInsertSameDataBy2Ways2()
      throws MetadataException, WriteProcessException, IOException {
    TsFileProcessor processor1 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo1 = new TsFileProcessorInfo(databaseInfo);
    processor1.setTsFileProcessorInfo(tsFileProcessorInfo1);
    this.databaseInfo.initTsFileProcessorInfo(processor1);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor1);
    // insert 100 rows (50 aligned, 50 non-aligned) by insertRow
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, i <= 50 ? deviceId : "root.vehicle.d2");
      record.addTuple(DataPoint.getDataPoint(dataType, "s" + i, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      if (i <= 50) {
        node.setAligned(true);
      }
      processor1.insert(node, new long[4]);
    }
    IMemTable memTable1 = processor1.getWorkMemTable();

    TsFileProcessor processor2 =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo2 = new TsFileProcessorInfo(databaseInfo);
    processor2.setTsFileProcessorInfo(tsFileProcessorInfo2);
    this.databaseInfo.initTsFileProcessorInfo(processor2);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor2);
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.setAligned(true);
    // insert 100 rows (50 aligned, 50 non-aligned) by insertRows
    insertRowsNode.setMixingAlignment(true);
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, i <= 50 ? deviceId : "root.vehicle.d2");
      record.addTuple(DataPoint.getDataPoint(dataType, "s" + i, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      if (i <= 50) {
        node.setAligned(true);
      }
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insert(insertRowsNode, new long[4]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());
  }

  @Test
  public void testWriteAndClose()
      throws IOException, WriteProcessException, MetadataException, ExecutionException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    processor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(processor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, processor);
    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();

    MeasurementPath fullPath =
        new MeasurementPath(
            deviceId,
            measurementId,
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(i, deviceId);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[4]);
    }

    // query data in memory
    tsfileResourcesForQuery.clear();
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertFalse(tsfileResourcesForQuery.isEmpty());
    assertFalse(tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath).isEmpty());
    List<ReadOnlyMemChunk> memChunks = tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath);
    for (ReadOnlyMemChunk chunk : memChunks) {
      IPointReader iterator = chunk.getPointReader();
      for (int num = 1; num <= 100; num++) {
        iterator.hasNextTimeValuePair();
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        assertEquals(num, timeValuePair.getTimestamp());
        assertEquals(num, timeValuePair.getValue().getInt());
      }
    }

    // close synchronously
    closeProcessorByFullFlush();

    assertTrue(processor.getTsFileResource().isClosed());
  }

  private void closeTsFileProcessor(TsFileProcessor unsealedTsFileProcessor)
      throws TsFileProcessorException {
    TsFileResource resource = unsealedTsFileProcessor.getTsFileResource();
    synchronized (resource) {
      for (IDeviceID deviceId : resource.getDevices()) {
        resource.updateEndTime(deviceId, resource.getStartTime(deviceId).get());
      }
      try {
        resource.close();
      } catch (IOException e) {
        throw new TsFileProcessorException(e);
      }
    }
  }

  private void closeProcessorByFullFlush() throws ExecutionException {
    try {
      while (!processor.alreadyMarkedClosing()) {
        final Future<?> closeFuture = processor.asyncCloseForFullFlush();
        if (closeFuture != null) {
          closeFuture.get();
        }
        if (!processor.alreadyMarkedClosing()) {
          processor.waitUntilFlushManagerReleased();
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private TsFileProcessor newTestProcessor(String path) throws IOException, WriteProcessException {
    TsFileProcessor newProcessor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(path),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo tsFileProcessorInfo = new TsFileProcessorInfo(databaseInfo);
    newProcessor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.databaseInfo.initTsFileProcessorInfo(newProcessor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, newProcessor);
    return newProcessor;
  }

  private InsertTabletNode genSingleMeasurementTablet(int rowCount, boolean isAligned)
      throws IllegalPathException {
    String[] measurements = new String[] {measurementId};
    TSDataType[] dataTypes = new TSDataType[] {dataType};
    MeasurementSchema[] schemas =
        new MeasurementSchema[] {new MeasurementSchema(measurementId, dataType, encoding)};
    long[] times = new long[rowCount];
    Object[] columns = new Object[] {new int[rowCount]};

    for (int i = 0; i < rowCount; i++) {
      times[i] = i;
      ((int[]) columns[0])[i] = i;
    }

    return new InsertTabletNode(
        new QueryId("test_write").genPlanNodeId(),
        new PartialPath(deviceId),
        isAligned,
        measurements,
        dataTypes,
        schemas,
        times,
        null,
        columns,
        rowCount);
  }

  private AlignedWritableMemChunk getAlignedMemChunk(IDeviceID targetDeviceId) {
    IWritableMemChunk memChunk =
        processor
            .getWorkMemTable()
            .getWritableMemChunk(targetDeviceId, AlignedPath.VECTOR_PLACEHOLDER);
    Assert.assertNotNull(memChunk);
    return (AlignedWritableMemChunk) memChunk;
  }

  private void assertAlignedTvListRamCostMatchesActual(IDeviceID targetDeviceId) {
    AlignedWritableMemChunk alignedMemChunk = getAlignedMemChunk(targetDeviceId);
    long actualRamCost = alignedMemChunk.getWorkingTVList().getRamSize();
    for (AlignedTVList sortedTVList : alignedMemChunk.getSortedList()) {
      actualRamCost += sortedTVList.getRamSize();
    }
    Assert.assertEquals(actualRamCost, processor.getWorkMemTable().getTVListsRamCost());
  }

  private InsertTabletNode genAlignedTablet(String[] measurements, int rowCount, long startTime)
      throws IllegalPathException {
    TSDataType[] dataTypes = new TSDataType[measurements.length];
    MeasurementSchema[] schemas = new MeasurementSchema[measurements.length];
    Object[] columns = new Object[measurements.length];
    for (int column = 0; column < measurements.length; column++) {
      dataTypes[column] = TSDataType.INT32;
      schemas[column] =
          new MeasurementSchema(measurements[column], TSDataType.INT32, TSEncoding.PLAIN);
      columns[column] = new int[rowCount];
      for (int row = 0; row < rowCount; row++) {
        ((int[]) columns[column])[row] = row;
      }
    }
    long[] times = new long[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = startTime + row;
    }

    InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath(deviceId),
            true,
            measurements,
            dataTypes,
            times,
            null,
            columns,
            rowCount);
    insertTabletNode.setMeasurementSchemas(schemas);
    return insertTabletNode;
  }

  private InsertTabletNode genInsertTableNode(long startTime, boolean isAligned)
      throws IllegalPathException {
    String deviceId = "root.sg.device5";
    String[] measurements = new String[3000];
    TSDataType[] dataTypes = new TSDataType[3000];
    TSEncoding[] encodings = new TSEncoding[3000];
    MeasurementSchema[] schemas = new MeasurementSchema[3000];
    for (int i = 0; i < 3000; i++) {
      measurements[i] = "s" + i;
      dataTypes[i] = TSDataType.INT64;
      encodings[i] = TSEncoding.PLAIN;
      schemas[i] = new MeasurementSchema(measurements[i], dataTypes[i], encodings[i]);
    }

    long[] times = new long[10];
    Object[] columns = new Object[3000];
    for (int i = 0; i < 3000; i++) {
      columns[i] = new long[10];
    }

    for (long r = 0; r < 10; r++) {
      times[(int) r] = r + startTime;
      for (int i = 0; i < 3000; i++) {
        ((long[]) columns[i])[(int) r] = r;
      }
    }

    InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath(deviceId),
            isAligned,
            measurements,
            dataTypes,
            times,
            null,
            columns,
            times.length);
    insertTabletNode.setMeasurementSchemas(schemas);

    return insertTabletNode;
  }

  private InsertTabletNode genInsertTableNodeFors3000ToS6000(long startTime, boolean isAligned)
      throws IllegalPathException {
    String deviceId = "root.sg.device5";
    String[] measurements = new String[3000];
    TSDataType[] dataTypes = new TSDataType[3000];
    TSEncoding[] encodings = new TSEncoding[3000];
    MeasurementSchema[] schemas = new MeasurementSchema[3000];
    for (int i = 0; i < 3000; i++) {
      measurements[i] = "s" + i + 3000;
      dataTypes[i] = TSDataType.INT64;
      encodings[i] = TSEncoding.PLAIN;
      schemas[i] = new MeasurementSchema(measurements[i], dataTypes[i], encodings[i]);
    }

    long[] times = new long[10];
    Object[] columns = new Object[3000];
    for (int i = 0; i < 3000; i++) {
      columns[i] = new long[10];
    }

    for (long r = 0; r < 10; r++) {
      times[(int) r] = r + startTime;
      for (int i = 0; i < 3000; i++) {
        ((long[]) columns[i])[(int) r] = r;
      }
    }

    InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath(deviceId),
            isAligned,
            measurements,
            dataTypes,
            times,
            null,
            columns,
            times.length);
    insertTabletNode.setMeasurementSchemas(schemas);

    return insertTabletNode;
  }
}
