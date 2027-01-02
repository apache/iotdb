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
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionInfo;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionTest;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IChunkHandle;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALFakeNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALByteBufferForTest;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.AbstractResultListener;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;
import org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryBlock;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.MemUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.db.utils.datastructure.TVList;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static junit.framework.TestCase.assertTrue;
import static org.apache.iotdb.db.storageengine.dataregion.DataRegionTest.buildInsertRowNodeByTSRecord;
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

  @Test
  public void testRegisterToTsFileCachesTableSchemaByVersion() throws IOException {
    processor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);

    final AtomicInteger supplierCalls = new AtomicInteger();
    final AtomicInteger secondTableSupplierCalls = new AtomicInteger();
    final AtomicLong tableCacheVersion = new AtomicLong(1);
    final TableSchema firstSchema = new TableSchema("table1");
    final TableSchema updatedSchema = new TableSchema("table1");
    final TableSchema secondTableSchema = new TableSchema("table2");

    processor.registerToTsFile(
        "table1",
        tableCacheVersion::get,
        tableName -> {
          if (supplierCalls.incrementAndGet() == 1) {
            tableCacheVersion.incrementAndGet();
            return firstSchema;
          }
          return updatedSchema;
        });
    processor.registerToTsFile(
        "table1",
        tableCacheVersion::get,
        tableName -> supplierCalls.incrementAndGet() == 1 ? firstSchema : updatedSchema);

    Assert.assertEquals(2, supplierCalls.get());
    Assert.assertSame(
        updatedSchema, processor.getWriter().getSchema().getTableSchemaMap().get("table1"));

    final AtomicInteger registrationVersionReads = new AtomicInteger();
    final AtomicInteger racingSchemaCalls = new AtomicInteger();
    final AtomicLong racingCacheVersion = new AtomicLong(10);
    final TableSchema staleSchema = new TableSchema("race_table");
    final TableSchema currentSchema = new TableSchema("race_table");
    processor.registerToTsFile(
        "race_table",
        () ->
            registrationVersionReads.incrementAndGet() == 4
                ? racingCacheVersion.incrementAndGet()
                : racingCacheVersion.get(),
        tableName -> racingSchemaCalls.incrementAndGet() == 1 ? staleSchema : currentSchema);

    Assert.assertEquals(2, racingSchemaCalls.get());
    Assert.assertSame(
        currentSchema, processor.getWriter().getSchema().getTableSchemaMap().get("race_table"));

    processor.registerToTsFile(
        "table2",
        tableCacheVersion::get,
        tableName -> {
          secondTableSupplierCalls.incrementAndGet();
          return secondTableSchema;
        });

    Assert.assertEquals(1, secondTableSupplierCalls.get());
    Assert.assertSame(
        secondTableSchema, processor.getWriter().getSchema().getTableSchemaMap().get("table2"));

    tableCacheVersion.incrementAndGet();
    processor.registerToTsFile(
        "table1",
        tableCacheVersion::get,
        tableName -> supplierCalls.incrementAndGet() == 1 ? firstSchema : updatedSchema);

    Assert.assertEquals(3, supplierCalls.get());
    Assert.assertSame(
        updatedSchema, processor.getWriter().getSchema().getTableSchemaMap().get("table1"));
  }

  @Test
  public void testDeletionDuringFlushCompletionIsPersisted() throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      processor =
          new TsFileProcessor(
              database,
              SystemFileFactory.INSTANCE.getFile(filePath),
              databaseInfo,
              this::closeTsFileProcessor,
              (tsFileProcessor, updateMap, systemFlushTime) -> {
                // Take over flushing after asyncClose's guard, before FlushManager registration.
                tsFileProcessor.setManagedByFlushManager(true);
              },
              true);
      processor.setTsFileProcessorInfo(new TsFileProcessorInfo(databaseInfo));
      databaseInfo.initTsFileProcessorInfo(processor);
      TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
      processor.asyncClose();
      Assert.assertNull(processor.getWorkMemTable());

      MeasurementPath path = new MeasurementPath(deviceId + "." + measurementId);
      TreeDeletionEntry deletion = new TreeDeletionEntry(path, Long.MIN_VALUE, Long.MAX_VALUE);
      FutureTask<Void> flush =
          new FutureTask<>(
              () -> {
                processor.flushOneMemTable();
                return null;
              });
      Thread flushThread = new Thread(flush, "test-flush-deletion-completion");
      Object flushingMemTables = processor.getFlushingMemTable();
      long monitorOwner = Thread.currentThread().getId();
      try {
        synchronized (flushingMemTables) {
          flushThread.start();
          // On the old path the flush has already scanned modifications when it reaches this
          // monitor. The fixed path reaches it before scanning and releasing the memtable.
          await()
              .atMost(30, TimeUnit.SECONDS)
              .until(
                  () -> {
                    ThreadInfo info =
                        ManagementFactory.getThreadMXBean().getThreadInfo(flushThread.getId());
                    return info != null
                        && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockOwnerId() == monitorOwner
                        && info.getLockInfo().getIdentityHashCode()
                            == System.identityHashCode(flushingMemTables);
                  });
          assertTrue(processor.deleteDataInMemory(deletion));
        }
      } finally {
        try {
          flush.get(30, TimeUnit.SECONDS);
        } finally {
          processor.setManagedByFlushManager(false);
        }
      }
      assertEquals(0, processor.getFlushingMemTableSize());
      assertEquals(
          Collections.singletonList(deletion),
          ModificationFile.readAllModifications(new File(filePath), false));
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
    testDeletionWALWithoutWorkingMemTable(false);
  }

  @Test
  public void testTableDeletionWALWithoutWorkingMemTable() throws Exception {
    testDeletionWALWithoutWorkingMemTable(true);
  }

  private void testDeletionWALWithoutWorkingMemTable(boolean tableModel) throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      processor =
          new TsFileProcessor(
              database,
              SystemFileFactory.INSTANCE.getFile(filePath),
              databaseInfo,
              this::closeTsFileProcessor,
              (tsFileProcessor, updateMap, systemFlushTime) -> {
                // Take over flushing after asyncClose's guard, before FlushManager registration.
                tsFileProcessor.setManagedByFlushManager(true);
              },
              true);
      processor.setTsFileProcessorInfo(new TsFileProcessorInfo(databaseInfo));
      databaseInfo.initTsFileProcessorInfo(processor);
      WALNode walNode =
          (WALNode)
              WALManager.getInstance()
                  .applyForWALNode(WALManager.getApplicantUniqueId(database, true));

      Assert.assertNull(processor.getWorkMemTable());
      logDeletionForTest(tableModel, 1);

      TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
      long memTableId = processor.getWorkMemTable().getMemTableId();
      logDeletionForTest(tableModel, 2);

      // Use the production close path, while keeping flush execution under test control.
      try {
        processor.asyncClose();
        Assert.assertNull(processor.getWorkMemTable());
        assertEquals(1, processor.getFlushingMemTableSize());
        processor.flushOneMemTable();
      } finally {
        processor.setManagedByFlushManager(false);
      }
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
              Assert.assertFalse(tableModel);
              DeleteDataNode deletion = (DeleteDataNode) entry.getValue();
              assertEquals(Long.MIN_VALUE, deletion.getDeleteStartTime());
              assertEquals(Long.MAX_VALUE, deletion.getDeleteEndTime());
              assertEquals(
                  Collections.singletonList(new MeasurementPath(deviceId + "." + measurementId)),
                  deletion.getPathList());
              memTableIds.add(entry.getMemTableId());
              searchIndexes.add(deletion.getSearchIndex());
            } else if (entry.getValue() instanceof RelationalDeleteDataNode) {
              Assert.assertTrue(tableModel);
              RelationalDeleteDataNode deletion = (RelationalDeleteDataNode) entry.getValue();
              assertEquals(
                  Collections.singletonList(
                      new TableDeletionEntry(
                          new DeletionPredicate("t2"),
                          new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE))),
                  deletion.getModEntries());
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

  private void logDeletionForTest(boolean tableModel, long searchIndex) throws Exception {
    WALFlushListener listener;
    if (tableModel) {
      RelationalDeleteDataNode deletion =
          new RelationalDeleteDataNode(
              new PlanNodeId(""),
              new TableDeletionEntry(
                  new DeletionPredicate("t2"), new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE)),
              database);
      deletion.setSearchIndex(searchIndex);
      listener = processor.logDeleteDataNodeInWAL(deletion);
    } else {
      DeleteDataNode deletion =
          new DeleteDataNode(
              new PlanNodeId(""),
              Collections.singletonList(new MeasurementPath(deviceId + "." + measurementId)),
              Long.MIN_VALUE,
              Long.MAX_VALUE);
      deletion.setSearchIndex(searchIndex);
      listener = processor.logDeleteDataNodeInWAL(deletion);
    }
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
    NonAlignedFullPath fullPath =
        new NonAlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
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
    processor.syncClose();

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
    NonAlignedFullPath fullPath =
        new NonAlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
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
    processor.syncClose();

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
    NonAlignedFullPath fullPath =
        new NonAlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
            new MeasurementSchema(
                measurementId,
                TSDataType.TEXT,
                TSEncoding.PLAIN,
                CompressionType.UNCOMPRESSED,
                props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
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
    processor.syncClose();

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
    AlignedFullPath fullPath =
        new AlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
            Collections.singletonList(measurementId),
            Collections.singletonList(
                new MeasurementSchema(
                    measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props)));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.setAligned(true);
      processor.insert(rowNode, new long[5]);
    }

    // add another point time = 1, value = 1
    TSRecord record = new TSRecord(deviceId, 1);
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
    processor.syncClose();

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
    AlignedFullPath fullPath =
        new AlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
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
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, measurementId, String.valueOf(i)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.setAligned(true);
      processor.insert(rowNode, new long[5]);
    }
    // add another point time = 1, value = "1"
    TSRecord record = new TSRecord(deviceId, 1);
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
    processor.syncClose();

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
    processor.insertTablet(
        genInsertTableNode(0, true),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    IMemTable memTable = processor.getWorkMemTable();
    // Pins the exact container cost: one LazyBlockList per written column plus its slot array.
    Assert.assertEquals(1909168, memTable.getTVListsRamCost());
    processor.insertTablet(
        genInsertTableNode(100, true),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    Assert.assertEquals(1909168, memTable.getTVListsRamCost());
    processor.insertTablet(
        genInsertTableNode(200, true),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    Assert.assertEquals(1909168, memTable.getTVListsRamCost());
    Assert.assertEquals(90000, memTable.getTotalPointsNum());
    Assert.assertEquals(720360, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    }
    Assert.assertEquals(1910784, memTable.getTVListsRamCost());
    Assert.assertEquals(90100, memTable.getTotalPointsNum());
    Assert.assertEquals(721560, memTable.memSize());
  }

  @Test
  public void alignedTabletDoesNotChargePrimitiveArrayForFailedOnlyBlock()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    final int rowCount = PrimitiveArrayManager.ARRAY_SIZE + 2;
    final List<int[]> rangeList = Collections.singletonList(new int[] {0, rowCount - 1});

    final TsFileProcessor expectedProcessor = newTestProcessor(filePath + ".expected");
    final TSStatus[] expectedResults = new TSStatus[rowCount];
    Arrays.fill(expectedResults, RpcUtils.SUCCESS_STATUS);
    expectedProcessor.insertTablet(
        genSingleMeasurementTablet(rowCount, true), rangeList, expectedResults, false, new long[5]);

    final TsFileProcessor actualProcessor = newTestProcessor(filePath + ".actual");
    final TSStatus[] actualResults = new TSStatus[rowCount];
    Arrays.fill(actualResults, RpcUtils.SUCCESS_STATUS);
    final int failedIndex = rowCount - 2;
    actualResults[failedIndex] = RpcUtils.getStatus(TSStatusCode.OUT_OF_TTL, "failed row");
    actualProcessor.insertTablet(
        genSingleMeasurementTablet(rowCount, true), rangeList, actualResults, false, new long[5]);

    // The failed-only block never materializes its value array, so the only difference from the
    // expected processor is the primitive array payload+header; the slot reference is charged once
    // by the container model and is identical on both sides.
    Assert.assertEquals(
        expectedProcessor.getWorkMemTable().getTVListsRamCost()
            - AlignedTVList.primitiveArrayMemCost(dataType),
        actualProcessor.getWorkMemTable().getTVListsRamCost());
    Assert.assertEquals(
        TSStatusCode.OUT_OF_TTL.getStatusCode(), actualResults[failedIndex].getCode());
  }

  @Test
  public void alignedTabletOnlyChargesMaterializedPrimitiveArrays()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".lazy-allocation");
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, PrimitiveArrayManager.ARRAY_SIZE, 0),
        Collections.singletonList(new int[] {0, PrimitiveArrayManager.ARRAY_SIZE}),
        new TSStatus[PrimitiveArrayManager.ARRAY_SIZE],
        true,
        new long[5]);

    long ramCostBeforeNewBlock = processor.getWorkMemTable().getTVListsRamCost();
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0"}, 1, PrimitiveArrayManager.ARRAY_SIZE),
        Collections.singletonList(new int[] {0, 1}),
        new TSStatus[1],
        true,
        new long[5]);

    // A new block charges the per-block cost (timestamps + headers/refs) plus the primitive array
    // of the newly materialized column; the column's slot reference is charged once by the
    // container model and is unchanged when the inner list grows by one slot (8-byte aligned).
    Assert.assertEquals(
        AlignedTVList.alignedTvListArrayMemCostWithoutPrimitiveArrays(
                new TSDataType[] {TSDataType.INT32, TSDataType.INT32}, null)
            + AlignedTVList.primitiveArrayMemCost(TSDataType.INT32),
        processor.getWorkMemTable().getTVListsRamCost() - ramCostBeforeNewBlock);
  }

  // Rewriting matching Binary timestamps replaces the two non-null payloads in place, preserving
  // the bitmap-null cell and releasing only the prior payload memory that was charged.
  @Test
  public void alignedBinaryTabletOverwriteReleasesReplacedTextDataMemory()
      throws IOException, WriteProcessException, IllegalPathException {
    processor = newTestProcessor(filePath + ".aligned-binary-overwrite");
    String[] oldValues = {"old-0", "old-1", "old-2"};
    processor.insertTablet(
        genAlignedBinaryTablet(oldValues),
        Collections.singletonList(new int[] {0, oldValues.length}),
        new TSStatus[oldValues.length],
        true,
        new long[5]);

    IMemTable memTable = processor.getWorkMemTable();
    long ramCostBeforeOverwrite = memTable.getTVListsRamCost();
    long arrayMemoryBeforeOverwrite = memTable.getArrayMemoryBlock().getUsedMemoryInBytes();
    long binaryMemoryBeforeOverwrite = memTable.getBinaryMemoryBlock().getUsedMemoryInBytes();
    long databaseCostBeforeOverwrite = databaseInfo.getMemCost();
    long memSizeBeforeOverwrite = memTable.memSize();
    String[] newValues = {"replacement-0", "replacement-1", "replacement-2"};
    InsertTabletNode overwriteTablet = genAlignedBinaryTablet(newValues);
    BitMap nullValues = new BitMap(newValues.length);
    nullValues.mark(2);
    overwriteTablet.setBitMaps(new BitMap[] {nullValues});
    processor.insertTablet(
        overwriteTablet,
        Collections.singletonList(new int[] {0, newValues.length}),
        new TSStatus[newValues.length],
        true,
        new long[5]);

    long reclaimedTextPayloadBytes = binaryColumnSize(oldValues, nullValues);
    long newTextPayloadBytes = binaryColumnSize(newValues, nullValues);
    Assert.assertEquals(
        arrayMemoryBeforeOverwrite, memTable.getArrayMemoryBlock().getUsedMemoryInBytes());
    Assert.assertEquals(
        binaryMemoryBeforeOverwrite - reclaimedTextPayloadBytes + newTextPayloadBytes,
        memTable.getBinaryMemoryBlock().getUsedMemoryInBytes());
    Assert.assertEquals(
        ramCostBeforeOverwrite - reclaimedTextPayloadBytes + newTextPayloadBytes,
        memTable.getTVListsRamCost());
    Assert.assertEquals(
        databaseCostBeforeOverwrite - reclaimedTextPayloadBytes + newTextPayloadBytes,
        databaseInfo.getMemCost());
    Assert.assertEquals(
        memSizeBeforeOverwrite + newTextPayloadBytes - reclaimedTextPayloadBytes,
        memTable.memSize());
    Assert.assertEquals(
        oldValues[2],
        getAlignedMemChunk(deviceId).getWorkingTVList().getBinaryByValueIndex(2, 0).toString());
  }

  // A full matching Tablet rewrite must preserve the TVList row count and fixed-array accounting
  // while replacing values across a TVList block boundary.
  @Test
  public void alignedTabletOverwriteReusesBlocksAndKeepsRamAccountingAccurate()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".aligned-overwrite");
    int rowCount = PrimitiveArrayManager.ARRAY_SIZE + 3;
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, rowCount, 0),
        Collections.singletonList(new int[] {0, rowCount}),
        new TSStatus[rowCount],
        true,
        new long[5]);

    AlignedTVList workingTVList = getAlignedMemChunk(deviceId).getWorkingTVList();
    long ramCostBeforeOverwrite = processor.getWorkMemTable().getTVListsRamCost();
    long memSizeBeforeOverwrite = processor.getWorkMemTable().memSize();
    InsertTabletNode overwriteTablet = genAlignedTablet(new String[] {"s0", "s1"}, rowCount, 0);
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      ((int[]) overwriteTablet.getColumns()[0])[rowIndex] = rowIndex + 1000;
    }

    processor.insertTablet(
        overwriteTablet,
        Collections.singletonList(new int[] {0, rowCount}),
        new TSStatus[rowCount],
        true,
        new long[5]);

    Assert.assertEquals(rowCount, workingTVList.rowCount());
    Assert.assertEquals(ramCostBeforeOverwrite, processor.getWorkMemTable().getTVListsRamCost());
    Assert.assertEquals(memSizeBeforeOverwrite, processor.getWorkMemTable().memSize());
    Assert.assertEquals(1000, workingTVList.getIntByValueIndex(0, 0));
    Assert.assertEquals(
        1000 + PrimitiveArrayManager.ARRAY_SIZE,
        workingTVList.getIntByValueIndex(PrimitiveArrayManager.ARRAY_SIZE, 0));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // A shorter matching Tablet replaces only the suffix, retaining the earlier rows and avoiding
  // reservations for another timestamp or value-array block.
  @Test
  public void alignedTabletOverwriteMatchingSuffixKeepsRamAccountingAccurate()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".aligned-overwrite-suffix");
    int initialRowCount = PrimitiveArrayManager.ARRAY_SIZE + 5;
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, initialRowCount, 0),
        Collections.singletonList(new int[] {0, initialRowCount}),
        new TSStatus[initialRowCount],
        true,
        new long[5]);

    AlignedTVList workingTVList = getAlignedMemChunk(deviceId).getWorkingTVList();
    long ramCostBeforeOverwrite = processor.getWorkMemTable().getTVListsRamCost();
    int suffixRowCount = 8;
    int suffixStartTime = initialRowCount - suffixRowCount;
    InsertTabletNode overwriteTablet =
        genAlignedTablet(new String[] {"s0", "s1"}, suffixRowCount, suffixStartTime);
    for (int rowIndex = 0; rowIndex < suffixRowCount; rowIndex++) {
      ((int[]) overwriteTablet.getColumns()[0])[rowIndex] += suffixStartTime + 2000;
    }

    processor.insertTablet(
        overwriteTablet,
        Collections.singletonList(new int[] {0, suffixRowCount}),
        new TSStatus[suffixRowCount],
        true,
        new long[5]);

    Assert.assertEquals(initialRowCount, workingTVList.rowCount());
    Assert.assertEquals(ramCostBeforeOverwrite, processor.getWorkMemTable().getTVListsRamCost());
    Assert.assertEquals(
        PrimitiveArrayManager.ARRAY_SIZE, workingTVList.getTime(PrimitiveArrayManager.ARRAY_SIZE));
    Assert.assertEquals(
        PrimitiveArrayManager.ARRAY_SIZE + 2000,
        workingTVList.getIntByValueIndex(PrimitiveArrayManager.ARRAY_SIZE, 0));
    Assert.assertEquals(
        suffixStartTime + 2000, workingTVList.getIntByValueIndex(suffixStartTime, 0));
    Assert.assertEquals(initialRowCount - 1L, workingTVList.getTime(initialRowCount - 1));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // Bitmap-null cells retain their previous value during an aligned in-place overwrite and keep
  // their original memSize charge.
  @Test
  public void alignedTabletNullBitmapPreservesOverwriteMemSize()
      throws IllegalPathException, WriteProcessException {
    PrimitiveMemTable memTable = new PrimitiveMemTable(database, "0");
    memTable.insertAlignedTablet(genAlignedTablet(new String[] {"s0"}, 3, 0), 0, 3, null);
    long memSizeBeforeOverwrite = memTable.memSize();

    InsertTabletNode overwriteTablet = genAlignedTablet(new String[] {"s0"}, 3, 0);
    BitMap nullValues = new BitMap(3);
    nullValues.mark(1);
    overwriteTablet.setBitMaps(new BitMap[] {nullValues});
    memTable.insertAlignedTablet(overwriteTablet, 0, 3, null);

    Assert.assertEquals(memSizeBeforeOverwrite, memTable.memSize());
    IDeviceID targetDeviceId = IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId);
    AlignedWritableMemChunkGroup chunkGroup =
        (AlignedWritableMemChunkGroup) memTable.getWritableMemChunkGroup(targetDeviceId);
    Assert.assertEquals(
        1, chunkGroup.getAlignedMemChunk().getWorkingTVList().getIntByValueIndex(1, 0));
  }

  // A WAL-restored sparse aligned memtable has no insertion charge history. Replaying a matching
  // Tablet must leave memSize equal to final TVList contents, including retained Binary bytes.
  @Test
  public void alignedTabletRecoveryRecalculatesMemSizeFromStoredValues()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".aligned-overwrite-sparse-charges");
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0"}, 10, 0),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    processor.insertTablet(
        genAlignedTablet(new String[] {"s1"}, 10, 10),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);

    IMemTable memTable = processor.getWorkMemTable();
    Assert.assertEquals(320, memTable.memSize());
    WALByteBufferForTest walBuffer =
        new WALByteBufferForTest(ByteBuffer.allocate(memTable.serializedSize()));
    memTable.serializeToWAL(walBuffer);
    Assert.assertEquals(walBuffer.getBuffer().capacity(), walBuffer.getBuffer().position());
    memTable =
        AbstractMemTable.Factory.create(
            new DataInputStream(new ByteArrayInputStream(walBuffer.getBuffer().array())));
    Assert.assertEquals(320, memTable.memSize());
    memTable.insertAlignedTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, 20, 0), 0, 20, new TSStatus[20]);

    memTable.recalculateMemSizeFromTVLists();
    Assert.assertEquals(400, memTable.memSize());

    String[] binaryValues = {"a", "bb", "ccc"};
    memTable.insertAlignedTablet(
        genAlignedBinaryTablet(binaryValues), 0, binaryValues.length, null);
    memTable.recalculateMemSizeFromTVLists();
    Assert.assertEquals(
        400 + binaryValues.length * (Long.BYTES + Integer.BYTES) + binaryColumnSize(binaryValues),
        memTable.memSize());
  }

  // Recalculating a non-aligned memtable after recovery counts each stored timestamp and value.
  @Test
  public void nonAlignedRecoveryRecalculatesMemSizeFromNonNullValues()
      throws IllegalPathException, WriteProcessException {
    IMemTable memTable = new PrimitiveMemTable(database, "0");
    InsertTabletNode tablet = genSingleMeasurementTablet(3, false);
    memTable.insertTablet(tablet, 0, 3);

    memTable.recalculateMemSizeFromTVLists();

    Assert.assertEquals(3 * (Long.BYTES + Integer.BYTES), memTable.memSize());
  }

  // A non-aligned Binary Tablet with a bitmap null must update MemTable accounting during the
  // chunk group's row scan while preserving the group's physical Binary-size estimate.
  @Test
  public void nonAlignedTabletSharesItsMemSizeScanWithChunkAccounting()
      throws IllegalPathException, WriteProcessException {
    IMemTable memTable = new PrimitiveMemTable(database, "0");
    String measurement = "sText";
    long[] times = {0, 1, 2};
    Binary[] values = {
      new Binary("first".getBytes(StandardCharsets.UTF_8)),
      new Binary("ignored".getBytes(StandardCharsets.UTF_8)),
      new Binary("last".getBytes(StandardCharsets.UTF_8))
    };
    BitMap nulls = new BitMap(times.length);
    nulls.mark(1);
    InsertTabletNode tablet =
        new InsertTabletNode(
            new QueryId("non_aligned_accounting").genPlanNodeId(),
            new PartialPath(deviceId),
            false,
            new String[] {measurement},
            new TSDataType[] {TSDataType.TEXT},
            new MeasurementSchema[] {new MeasurementSchema(measurement, TSDataType.TEXT, encoding)},
            times,
            new BitMap[] {nulls},
            new Object[] {values},
            times.length);

    memTable.insertTablet(tablet, 0, times.length);

    Assert.assertEquals(2L * (Long.BYTES + TSDataType.TEXT.getDataTypeSize()), memTable.memSize());
    IWritableMemChunkGroup group =
        ((AbstractMemTable) memTable)
            .getWritableMemChunkGroup(IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId));
    Assert.assertEquals(group.calculateActualMemSizeFromTVLists(), group.getMemSize());
  }

  // Deleting aligned values removes their fixed-width charge while retained timestamp and index
  // rows remain charged after every value column has been deleted.
  @Test
  public void alignedDeleteReleasesColumnValuesAndRetainsRowAccounting()
      throws IllegalPathException, WriteProcessException {
    PrimitiveMemTable memTable = new PrimitiveMemTable(database, "0");
    memTable.insertAlignedTablet(genAlignedTablet(new String[] {"s0", "s1"}, 4, 0), 0, 4, null);
    Assert.assertEquals(
        4 * (Long.BYTES + Integer.BYTES) + 4 * Integer.BYTES + 4 * Integer.BYTES,
        memTable.memSize());

    memTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s0", TSDataType.INT32), 1, 2),
        false);
    Assert.assertEquals(
        4 * (Long.BYTES + Integer.BYTES) + 2 * Integer.BYTES + 4 * Integer.BYTES,
        memTable.memSize());

    memTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s1", TSDataType.INT32), 0, 3),
        false);
    Assert.assertEquals(4 * (Long.BYTES + Integer.BYTES) + 2 * Integer.BYTES, memTable.memSize());

    memTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s0", TSDataType.INT32), 0, 3),
        false);
    Assert.assertEquals(4 * (Long.BYTES + Integer.BYTES), memTable.memSize());
  }

  // Bitmap-compacted non-aligned rows disappear on deletion. Binary deletion removes charged
  // payloads, and a subsequent overwrite reclaims physical payloads while subtracting only payloads
  // still present in memSize.
  @Test
  public void nonAlignedAndBinaryDeletesReleaseMemSize()
      throws IllegalPathException, WriteProcessException {
    PrimitiveMemTable bitmapNullMemTable = new PrimitiveMemTable(database, "0");
    InsertTabletNode bitmapNullTablet = genSingleMeasurementTablet(4, false);
    BitMap bitmapNullValues = new BitMap(4);
    bitmapNullValues.mark(1);
    bitmapNullTablet.setBitMaps(new BitMap[] {bitmapNullValues});
    bitmapNullMemTable.insertTablet(bitmapNullTablet, 0, 4);
    Assert.assertEquals(3 * (Long.BYTES + Integer.BYTES), bitmapNullMemTable.memSize());
    bitmapNullMemTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s0", TSDataType.INT32), 0, 3),
        false);
    Assert.assertEquals(0, bitmapNullMemTable.memSize());

    PrimitiveMemTable nonAlignedMemTable = new PrimitiveMemTable(database, "0");
    nonAlignedMemTable.insertTablet(genSingleMeasurementTablet(4, false), 0, 4);
    Assert.assertEquals(4 * (Long.BYTES + Integer.BYTES), nonAlignedMemTable.memSize());
    nonAlignedMemTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s0", TSDataType.INT32), 1, 2),
        false);
    Assert.assertEquals(4 * Long.BYTES + 2 * Integer.BYTES, nonAlignedMemTable.memSize());
    nonAlignedMemTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".s0", TSDataType.INT32), 0, 3),
        false);
    Assert.assertEquals(0, nonAlignedMemTable.memSize());

    PrimitiveMemTable alignedBinaryMemTable = new PrimitiveMemTable(database, "0");
    String[] binaryValues = {"a", "bb", "ccc"};
    alignedBinaryMemTable.insertAlignedTablet(
        genAlignedBinaryTablet(binaryValues), 0, binaryValues.length, null);
    alignedBinaryMemTable.addTextDataSize(binaryColumnSize(binaryValues));
    Assert.assertEquals(
        binaryValues.length * (Long.BYTES + Integer.BYTES) + binaryColumnSize(binaryValues),
        alignedBinaryMemTable.memSize());
    alignedBinaryMemTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".sText", TSDataType.TEXT), 1, 1),
        false);
    Assert.assertEquals(
        binaryValues.length * (Long.BYTES + Integer.BYTES)
            + binaryColumnSize(new String[] {"a", "ccc"}),
        alignedBinaryMemTable.memSize());

    String[] replacementBinaryValues = {"replacement-a", "replacement-b", "replacement-c"};
    IWritableMemChunkGroup.MemSizeWriteResult overwriteResult =
        alignedBinaryMemTable.insertAlignedTabletWithMemoryDelta(
            genAlignedBinaryTablet(replacementBinaryValues),
            0,
            replacementBinaryValues.length,
            null);
    Assert.assertEquals(
        binaryColumnSize(binaryValues), overwriteResult.reclaimedPhysicalTextPayloadBytes());
    Assert.assertEquals(
        binaryColumnSize(new String[] {"a", "ccc"}),
        overwriteResult.reclaimedMemSizeTextPayloadBytes());
    alignedBinaryMemTable.addTextDataSize(binaryColumnSize(replacementBinaryValues));
    alignedBinaryMemTable.releaseTextDataSize(overwriteResult.reclaimedMemSizeTextPayloadBytes());
    Assert.assertEquals(
        binaryValues.length * (Long.BYTES + Integer.BYTES)
            + binaryColumnSize(replacementBinaryValues),
        alignedBinaryMemTable.memSize());
    IWritableMemChunkGroup alignedBinaryChunkGroup =
        alignedBinaryMemTable.getWritableMemChunkGroup(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId));
    Assert.assertEquals(
        alignedBinaryChunkGroup.calculateActualMemSizeFromTVLists(),
        alignedBinaryChunkGroup.getMemSize());

    alignedBinaryMemTable.delete(
        new TreeDeletionEntry(new MeasurementPath(deviceId + ".sText", TSDataType.TEXT), 0, 2),
        false);
    Assert.assertEquals(
        binaryValues.length * (Long.BYTES + Integer.BYTES), alignedBinaryMemTable.memSize());
  }

  @Test
  public void alignedRowOnlyChargesMaterializedPrimitiveArrays()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".lazy-row-allocation");
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, PrimitiveArrayManager.ARRAY_SIZE, 0),
        Collections.singletonList(new int[] {0, PrimitiveArrayManager.ARRAY_SIZE}),
        new TSStatus[PrimitiveArrayManager.ARRAY_SIZE],
        true,
        new long[5]);

    long ramCostBeforeNewBlock = processor.getWorkMemTable().getTVListsRamCost();
    TSRecord record = new TSRecord(deviceId, PrimitiveArrayManager.ARRAY_SIZE);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, "s0", "1"));
    InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
    rowNode.setAligned(true);
    processor.insert(rowNode, new long[5]);

    // A new block charges the per-block cost (timestamps + headers/refs) plus the primitive array
    // of the newly materialized column; the column's slot reference is charged once by the
    // container model and is unchanged when the inner list grows by one slot (8-byte aligned).
    Assert.assertEquals(
        AlignedTVList.alignedTvListArrayMemCostWithoutPrimitiveArrays(
                new TSDataType[] {TSDataType.INT32, TSDataType.INT32}, null)
            + AlignedTVList.primitiveArrayMemCost(TSDataType.INT32),
        processor.getWorkMemTable().getTVListsRamCost() - ramCostBeforeNewBlock);
  }

  @Test
  public void alignedBitmapMemoryAccountingMatchesActualAllocations()
      throws MetadataException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".bitmap-accounting");
    int denseRowCount = PrimitiveArrayManager.ARRAY_SIZE * 2 + 1;
    processor.insertTablet(
        genAlignedTablet(new String[] {"s0", "s1"}, denseRowCount, 0),
        Collections.singletonList(new int[] {0, denseRowCount}),
        new TSStatus[denseRowCount],
        true,
        new long[5]);

    AlignedWritableMemChunk alignedMemChunk = getAlignedMemChunk(deviceId);
    Assert.assertNull(alignedMemChunk.getWorkingTVList().getBitMaps());
    assertAlignedTvListRamCostMatchesActual(deviceId);

    InsertTabletNode nullTablet = genAlignedTablet(new String[] {"s0", "s1"}, 2, denseRowCount);
    BitMap secondColumnNulls = new BitMap(2);
    secondColumnNulls.markAll();
    nullTablet.setBitMaps(new BitMap[] {null, secondColumnNulls});
    processor.insertTablet(
        nullTablet,
        Arrays.asList(new int[] {0, 1}, new int[] {1, 2}),
        new TSStatus[2],
        true,
        new long[5]);

    List<BitMap> secondColumnBitMaps = alignedMemChunk.getWorkingTVList().getBitMaps().get(1);
    Assert.assertNull(secondColumnBitMaps.get(0));
    Assert.assertNull(secondColumnBitMaps.get(1));
    Assert.assertNotNull(secondColumnBitMaps.get(2));
    assertAlignedTvListRamCostMatchesActual(deviceId);

    TSRecord extendedColumnRecord = new TSRecord(deviceId, denseRowCount + 2L);
    extendedColumnRecord.addTuple(DataPoint.getDataPoint(TSDataType.INT32, "s2", "1"));
    InsertRowNode extendedColumnRow = buildInsertRowNodeByTSRecord(extendedColumnRecord);
    extendedColumnRow.setAligned(true);
    processor.insert(extendedColumnRow, new long[5]);

    int extendedColumnIndex = alignedMemChunk.getMeasurementIndex("s2");
    Assert.assertNull(
        alignedMemChunk.getWorkingTVList().getValues().get(extendedColumnIndex).get(0));
    Assert.assertNull(
        alignedMemChunk.getWorkingTVList().getValues().get(extendedColumnIndex).get(1));
    List<BitMap> extendedColumnBitMaps =
        alignedMemChunk.getWorkingTVList().getBitMaps().get(extendedColumnIndex);
    Assert.assertNull(extendedColumnBitMaps.get(0));
    Assert.assertNull(extendedColumnBitMaps.get(1));
    Assert.assertNotNull(extendedColumnBitMaps.get(2));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  @Test
  public void alignedStructureMemoryAccountingSurvivesRepeatedSortAndOutOfOrderWrites()
      throws ExecutionException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".sort-structure-accounting");
    insertAlignedRow(processor, deviceId, 100L, false);
    insertAlignedRow(processor, deviceId, 50L, false);
    assertAlignedTvListRamCostMatchesActual(deviceId);

    for (int i = 1; i <= 10; i++) {
      AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
      list.sort();
      Assert.assertNotNull(list.getSegmentMovedMap());

      insertAlignedRow(processor, deviceId, 50L - i, false);
      Assert.assertNull(list.getSegmentMovedMap());
      assertAlignedTvListRamCostMatchesActual(deviceId);
    }

    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    list.sort();
    Assert.assertNotNull(list.getSegmentMovedMap());

    // In-order write retains segmentMovedMap, charging its bytes into structureMemoryBlock.
    insertAlignedRow(processor, deviceId, 200L, false);
    Assert.assertNotNull(list.getSegmentMovedMap());
    assertAlignedTvListRamCostMatchesActual(deviceId);

    // Next out-of-order write clears segmentMovedMap and releases only the accounted bytes.
    insertAlignedRow(processor, deviceId, 1L, false);
    Assert.assertNull(list.getSegmentMovedMap());
    assertAlignedTvListRamCostMatchesActual(deviceId);

    processor.syncClose();
    assertEquals(0, databaseInfo.getMemCost());
  }

  @Test
  public void alignedStructureMemoryAccountingSurvivesMultiDeviceSortAndOutOfOrderBatch()
      throws ExecutionException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".multi-device-sort-accounting");
    String[] devices = {
      "root.vehicle.sort_d0", "root.vehicle.sort_d1", "root.vehicle.sort_d2", "root.vehicle.sort_d3"
    };

    for (String targetDevice : devices) {
      insertAlignedRow(processor, targetDevice, 100L, false);
      insertAlignedRow(processor, targetDevice, 50L, false);
    }
    for (String targetDevice : devices) {
      AlignedTVList list = getAlignedMemChunk(targetDevice).getWorkingTVList();
      list.sort();
      Assert.assertNotNull(list.getSegmentMovedMap());
    }

    InsertRowsNode batch = new InsertRowsNode(new PlanNodeId("multi-device-sort"));
    for (int i = 0; i < devices.length; i++) {
      TSRecord record = new TSRecord(devices[i], 10L);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "10"));
      InsertRowNode row = buildInsertRowNodeByTSRecord(record);
      row.setAligned(true);
      batch.addOneInsertRowNode(row, i);
    }
    processor.insertRows(batch, new long[5]);

    long expectedArrayBytes = 0;
    long expectedStructureBytes = 0;
    long expectedTotalBytes = 0;
    for (String targetDevice : devices) {
      AlignedTVList list = getAlignedMemChunk(targetDevice).getWorkingTVList();
      Assert.assertNull(list.getSegmentMovedMap());
      expectedArrayBytes += list.getArrayRamSize();
      expectedStructureBytes += list.getStructureRamSize();
      expectedTotalBytes += list.calculateRamSize().getRamSize();
    }
    IMemTable table = processor.getWorkMemTable();
    Assert.assertEquals(expectedArrayBytes, table.getArrayMemoryBlock().getUsedMemoryInBytes());
    Assert.assertEquals(
        expectedStructureBytes, table.getStructureMemoryBlock().getUsedMemoryInBytes());
    Assert.assertEquals(expectedTotalBytes, table.getTVListsRamCost());

    processor.syncClose();
    assertEquals(0, databaseInfo.getMemCost());
  }

  @Test
  public void alignedStructureMemoryAccountingSurvivesCloneAndPartialCloneReplacement()
      throws ExecutionException, WriteProcessException, IOException, IllegalPathException {
    processor = newTestProcessor(filePath + ".clone-sort-structure-accounting");
    insertAlignedRow(processor, deviceId, 100L, false);
    insertAlignedRow(processor, deviceId, 50L, false);
    assertAlignedTvListRamCostMatchesActual(deviceId);

    // Simulate query-side clone-on-write replacing the working TVList, followed by query sort and
    // an out-of-order write that clears segmentMovedMap.
    AlignedWritableMemChunk memChunk = getAlignedMemChunk(deviceId);
    AlignedTVList original = memChunk.getWorkingTVList();
    AlignedTVList fullClone = original.clone();
    memChunk.setWorkingTVList(fullClone);
    fullClone.sort();
    Assert.assertNotNull(fullClone.getSegmentMovedMap());

    insertAlignedRow(processor, deviceId, 40L, false);
    Assert.assertNull(fullClone.getSegmentMovedMap());
    assertAlignedTvListRamCostMatchesActual(deviceId);

    // Repeat for partial clone replacement.
    AlignedTVList.PartialClonePlan plan = fullClone.preparePartialClone(Collections.singleton(0));
    plan.commit();
    AlignedTVList partialClone = plan.getCloneList();
    memChunk.setWorkingTVList(partialClone);
    partialClone.sort();
    Assert.assertNotNull(partialClone.getSegmentMovedMap());

    insertAlignedRow(processor, deviceId, 30L, false);
    Assert.assertNull(partialClone.getSegmentMovedMap());
    assertAlignedTvListRamCostMatchesActual(deviceId);

    original.clear();
    fullClone.clear();
    processor.syncClose();
    assertEquals(0, databaseInfo.getMemCost());
  }

  @Test
  public void alignedTabletRamCostSnapshotUsesSingleDeviceFastPath() {
    IMemTable memTable = new PrimitiveMemTable("root.snapshot", "0");
    IDeviceID firstDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.snapshot.d0");
    IDeviceID secondDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.snapshot.d1");
    List<int[]> rangeList = Collections.singletonList(new int[] {0, 2});

    int[] treeSplitCalls = {0};
    InsertTabletNode treeNode =
        new InsertTabletNode(new PlanNodeId("tree")) {
          @Override
          public IDeviceID getDeviceID(int rowIdx) {
            return firstDevice;
          }

          @Override
          public List<Pair<IDeviceID, Integer>> splitByDevice(int start, int end) {
            treeSplitCalls[0]++;
            return Collections.singletonList(new Pair<>(firstDevice, end));
          }
        };
    treeNode.setAligned(true);

    Assert.assertNotNull(
        TsFileProcessor.takeAlignedTVListRamCostSnapshot(memTable, treeNode, rangeList));
    Assert.assertEquals(0, treeSplitCalls[0]);

    int[] relationalSplitCalls = {0};
    RelationalInsertTabletNode relationalNode =
        new RelationalInsertTabletNode(new PlanNodeId("table")) {
          @Override
          public IDeviceID getDeviceID(int rowIdx) {
            return rowIdx == 0 ? firstDevice : secondDevice;
          }

          @Override
          public List<Pair<IDeviceID, Integer>> splitByDevice(int start, int end) {
            relationalSplitCalls[0]++;
            return Arrays.asList(new Pair<>(firstDevice, 1), new Pair<>(secondDevice, end));
          }
        };
    relationalNode.setAligned(true);

    Assert.assertNotNull(
        TsFileProcessor.takeAlignedTVListRamCostSnapshot(memTable, relationalNode, rangeList));
    Assert.assertEquals(1, relationalSplitCalls[0]);

    relationalNode.setSingleDevice();
    Assert.assertNotNull(
        TsFileProcessor.takeAlignedTVListRamCostSnapshot(memTable, relationalNode, rangeList));
    Assert.assertEquals(1, relationalSplitCalls[0]);
  }

  // Adding s1 to an existing device must charge one metadata entry on either write path.
  // Repeating the same write must reuse the entry.
  @Test
  public void alignedRowsChargeNewMeasurementsOnce() throws Exception {
    processor = newTestProcessor(filePath);
    long entryBytes =
        ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR);
    insertAlignedRow(processor, deviceId, 0, false);
    long before = getTsFileMetadataBytes();
    insertAlignedRow(processor, deviceId, 1, true);
    assertEquals(entryBytes, getTsFileMetadataBytes() - before);
    insertAlignedRow(processor, deviceId, 2, true);
    assertEquals(entryBytes, getTsFileMetadataBytes() - before);

    String otherDevice = "root.vehicle.d1";
    insertAlignedRow(processor, otherDevice, 0, false);
    before = getTsFileMetadataBytes();
    InsertRowsNode rows = new InsertRowsNode(new PlanNodeId("metadata"));
    rows.setAligned(true);
    for (int i = 0; i < 2; i++) {
      TSRecord record = new TSRecord(otherDevice, i + 1);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      record.addTuple(DataPoint.getDataPoint(dataType, "s1", "2"));
      InsertRowNode row = buildInsertRowNodeByTSRecord(record);
      row.setAligned(true);
      rows.addOneInsertRowNode(row, i);
    }
    processor.insertRows(rows, new long[5]);
    assertEquals(entryBytes, getTsFileMetadataBytes() - before);
  }

  // A deleted column between live fields must stay absent after recovery, even when some
  // handed-over lists predate the column. A later Tablet can reuse its name with a new type.
  @Test
  public void alignedSnapshotAllowsRecreatingDeletedColumnWithNewType() throws Exception {
    for (boolean handover : new boolean[] {false, true}) {
      IMemTable table = new PrimitiveMemTable(database, "0");
      InsertTabletNode first = genAlignedTablet(new String[] {"s0"}, 2, 0);
      table.insertAlignedTablet(first, 0, 2, null);
      IDeviceID device = first.getDeviceID(0);
      AlignedWritableMemChunk chunk =
          (AlignedWritableMemChunk)
              table.getWritableMemChunk(device, AlignedPath.VECTOR_PLACEHOLDER);
      if (handover) {
        chunk.handoverAlignedTvList();
      }
      InsertTabletNode text = genAlignedBinaryTablet(new String[] {"a", "b"});
      text.getTimes()[0] = 2;
      text.getTimes()[1] = 3;
      table.insertAlignedTablet(text, 0, 2, null);
      InsertTabletNode fields = genAlignedTablet(new String[] {"s2", "empty"}, 2, 2);
      BitMap empty = new BitMap(2);
      empty.markAll();
      fields.setBitMaps(new BitMap[] {null, empty});
      table.insertAlignedTablet(fields, 0, 2, null);
      assertEquals(
          2,
          table.delete(
              new TreeDeletionEntry(
                  new MeasurementPath(device, "sText"), Long.MIN_VALUE, Long.MAX_VALUE),
              true));
      assertFalse(chunk.containsMeasurement("sText"));

      IMemTable restored = roundTripAlignedMemTable(table);
      AlignedWritableMemChunk recovered =
          (AlignedWritableMemChunk)
              restored.getWritableMemChunk(device, AlignedPath.VECTOR_PLACEHOLDER);
      assertFalse(recovered.containsMeasurement("sText"));
      assertTrue(recovered.containsMeasurement("empty"));
      assertEquals(1, recovered.getMeasurementIndex("s2"));
      AlignedTVList list = recovered.getWorkingTVList();
      assertEquals(1, list.getIntByValueIndex(list.rowCount() - 1, 1));
      if (handover) {
        assertEquals(1, recovered.getSortedList().get(0).getTsDataTypes().size());
      }
      InsertTabletNode replacement = genAlignedTablet(new String[] {"sText"}, 1, 3);
      ((int[]) replacement.getColumns()[0])[0] = 99;
      restored.checkDataType(replacement);
      assertEquals(1, restored.insertAlignedTablet(replacement, 0, 1, null));
      assertEquals(
          99, list.getIntByValueIndex(list.rowCount() - 1, recovered.getMeasurementIndex("sText")));
      assertEquals(4, recovered.rowCount());
      restored.recalculateMemSizeFromTVLists();
      assertEquals(4L * (Long.BYTES + Integer.BYTES) + 5L * Integer.BYTES, restored.memSize());
    }
  }

  private IMemTable roundTripAlignedMemTable(IMemTable table) throws IOException {
    WALByteBufferForTest buffer =
        new WALByteBufferForTest(ByteBuffer.allocate(table.serializedSize()));
    table.serializeToWAL(buffer);
    assertEquals(table.serializedSize(), buffer.getBuffer().position());
    DataInputStream input =
        new DataInputStream(new ByteArrayInputStream(buffer.getBuffer().array()));
    IMemTable restored = AbstractMemTable.Factory.create(input);
    assertEquals(-1, input.read());
    return restored;
  }

  // Only the historical block receives a value. Closing the untouched open block must leave
  // the new column's array and null bitmap absent.
  @Test
  public void alignedOverwriteOfClosedBlockKeepsOpenBlockLazy() throws Exception {
    processor = newTestProcessor(filePath);
    int size = PrimitiveArrayManager.ARRAY_SIZE;
    List<int[]> ranges = Collections.singletonList(new int[] {0, 2 * size});
    insertAndMeasureArrayReservation(genAlignedTablet(new String[] {"s0"}, 2 * size, 0), ranges);
    InsertTabletNode historical = genAlignedTablet(new String[] {"s1"}, 2 * size, 0);
    BitMap nulls = new BitMap(2 * size);
    nulls.markRange(size, size);
    historical.setBitMaps(new BitMap[] {nulls});
    insertAndMeasureArrayReservation(historical, ranges);
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    assertEquals(2 * size, list.rowCount());
    assertEquals(size - 1, list.getIntByValueIndex(size - 1, 1));
    Assert.assertNull(list.getValues().get(1).get(1));
    long before = list.getArrayRamSize();
    long reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(new String[] {"s0"}, 1, 2L * size),
            Collections.singletonList(new int[] {0, 1}));
    assertTrue(reserved >= list.getArrayRamSize() - before);
    Assert.assertNull(list.getBitMaps());
    assertTrue(list.isNullValue(size, 1));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // Sorting creates a physical row index, so a matching Tablet appends a duplicate timestamp.
  // The appended value must remain visible to device and series scans filtered to that timestamp.
  @Test
  public void alignedIndexedWriteAppendsRowsVisibleToRegionScans() throws Exception {
    IMemTable table = new PrimitiveMemTable(database, "0");
    try {
      InsertTabletNode initial = genAlignedTablet(new String[] {"s0"}, 3, 0);
      initial.getTimes()[0] = 2;
      initial.getTimes()[2] = 0;
      BitMap nulls = new BitMap(3);
      nulls.mark(0);
      nulls.mark(2);
      initial.setBitMaps(new BitMap[] {nulls});
      table.insertAlignedTablet(initial, 0, 3, null);
      IDeviceID device = initial.getDeviceID(0);
      AlignedWritableMemChunk chunk =
          (AlignedWritableMemChunk)
              table.getWritableMemChunk(device, AlignedPath.VECTOR_PLACEHOLDER);
      AlignedTVList list = chunk.getWorkingTVList();
      list.sort();
      InsertTabletNode suffix = genAlignedTablet(new String[] {"s1"}, 1, 2);
      ((int[]) suffix.getColumns()[0])[0] = 99;
      table.insertAlignedTablet(suffix, 0, 1, null);
      assertEquals(4, list.rowCount());
      assertEquals(99, list.getIntByValueIndex(list.getValueIndex(3), 1));

      Map<String, List<IChunkHandle>> handles = new HashMap<>();
      table.queryForDeviceRegionScan(
          device, true, Long.MIN_VALUE, new HashMap<>(), handles, null, TimeFilterApi.eq(2));
      assertTrue(handles.containsKey("s1"));
      Assert.assertArrayEquals(new long[] {2, 2}, handles.get("s1").get(0).getPageStatisticsTime());
      handles.clear();
      table.queryForSeriesRegionScan(
          new AlignedFullPath(device, Arrays.asList("s0", "s1"), chunk.getSchemaList()),
          Long.MIN_VALUE,
          new HashMap<>(),
          handles,
          null,
          TimeFilterApi.eq(2));
      assertTrue(handles.containsKey("s1"));
      Assert.assertArrayEquals(new long[] {2, 2}, handles.get("s1").get(0).getPageStatisticsTime());

      List<IMeasurementSchema> physicalSchemas = chunk.getSchemaList();
      List<List<IMeasurementSchema>> querySchemas =
          Arrays.asList(
              Collections.singletonList(physicalSchemas.get(1)),
              Arrays.asList(physicalSchemas.get(1), physicalSchemas.get(0)));
      List<List<String>> queryMeasurements =
          Arrays.asList(Collections.singletonList("s1"), Arrays.asList("s1", "s0"));
      for (int queryIndex = 0; queryIndex < querySchemas.size(); queryIndex++) {
        handles.clear();
        table.queryForSeriesRegionScan(
            new AlignedFullPath(
                device, queryMeasurements.get(queryIndex), querySchemas.get(queryIndex)),
            Long.MIN_VALUE,
            new HashMap<>(),
            handles,
            Collections.emptyList(),
            TimeFilterApi.eq(2));
        assertTrue(handles.containsKey("s1"));
        Assert.assertArrayEquals(
            new long[] {2, 2}, handles.get("s1").get(0).getPageStatisticsTime());
        Assert.assertArrayEquals(new long[] {2}, handles.get("s1").get(0).getDataTime());
      }
    } finally {
      table.release();
    }
  }

  // An unsorted dense list must reserve only the arrays needed by its append path. Admission
  // previously charged one array and bitmap for every input row as a possible indexed overwrite.
  @Test
  public void alignedUnsortedDenseListDoesNotOverreserveOverwriteArrays() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(0);
    try {
      processor = newTestProcessor(filePath);
      int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
      int rows = 64 * blockSize;
      String[] fields = new String[16];
      for (int column = 0; column < fields.length; column++) {
        fields[column] = "s" + column;
      }
      InsertTabletNode initial = genAlignedTablet(fields, rows, 0);
      initial.getTimes()[0] = 1;
      initial.getTimes()[1] = 0;
      insertAndMeasureArrayReservation(initial, Collections.singletonList(new int[] {0, rows}));
      AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
      assertFalse(list.isSorted());
      long before = list.getArrayRamSize();

      long reserved =
          insertAndMeasureArrayReservation(
              genAlignedTablet(fields, blockSize / 2, rows - blockSize / 2),
              Collections.singletonList(new int[] {0, blockSize / 2}));

      long actualGrowth = list.getArrayRamSize() - before;
      long oneBlockBytes =
          AlignedTVList.alignedTvListArrayMemCost(
              genAlignedTablet(fields, 1, rows).getDataTypes(), null);
      assertEquals(rows + blockSize / 2, list.rowCount());
      assertTrue(reserved >= actualGrowth);
      assertTrue(reserved <= oneBlockBytes);
      assertAlignedTvListRamCostMatchesActual(deviceId);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // The matching maximum timestamp on an unsorted list is not a physical suffix. It must not
  // mark later Tablet ranges as position-uncertain or reserve arrays that their append won't use.
  @Test
  public void alignedUnsortedListDoesNotTriggerOverwriteReservationForLaterRanges()
      throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(0);
    try {
      processor = newTestProcessor(filePath);
      String[] fields = {"s0", "s1"};
      InsertTabletNode initial = genAlignedTablet(fields, 4, 0);
      initial.getTimes()[1] = 2;
      initial.getTimes()[2] = 1;
      insertAndMeasureArrayReservation(initial, Collections.singletonList(new int[] {0, 4}));
      AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
      assertFalse(list.isSorted());
      long before = list.getArrayRamSize();

      InsertTabletNode append = genAlignedTablet(fields, 3, 3);
      append.getTimes()[0] = 3;
      append.getTimes()[1] = 4;
      append.getTimes()[2] = 5;
      long reserved =
          insertAndMeasureArrayReservation(
              append, Arrays.asList(new int[] {0, 1}, new int[] {1, 3}));

      assertEquals(7, list.rowCount());
      assertEquals(0, list.getArrayRamSize() - before);
      assertEquals(0, reserved);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // A sorted TVList with an index cannot be overwritten in place. Appending its matching suffix
  // allocates the next block, including a sort-index array.
  @Test
  public void alignedIndexedWriteReservesAnAppendedBlock() throws Exception {
    processor = newTestProcessor(filePath);
    int size = PrimitiveArrayManager.ARRAY_SIZE;
    int rows = 8 * size;
    String[] fields = {"s0", "s1"};
    InsertTabletNode initial = genAlignedTablet(fields, rows, 0);
    for (int row = 0; row < rows; row++) {
      initial.getTimes()[row] = rows - row - 1;
    }
    insertAndMeasureArrayReservation(initial, Collections.singletonList(new int[] {0, rows}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    list.sort();
    Assert.assertNotNull(list.getIndices());
    long before = list.getArrayRamSize();
    long reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(fields, size, rows - size),
            Collections.singletonList(new int[] {0, size}));
    assertEquals(list.alignedTvListArrayMemCost(), reserved);
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertEquals(rows + size, list.rowCount());
    assertEquals(0, list.getIntByValueIndex(list.getValueIndex(rows - 1), 1));
    assertEquals(size - 1, list.getIntByValueIndex(list.getValueIndex(rows + size - 1), 1));
  }

  // A matching range on an indexed TVList appends. Null and failed cells stay null while the
  // newly populated column reserves only the appended block's value array and bitmap.
  @Test
  public void alignedIndexedWriteReservesAnAppendedSparseColumnBlock() throws Exception {
    processor = newTestProcessor(filePath);
    int size = PrimitiveArrayManager.ARRAY_SIZE;
    int rows = 6 * size;
    InsertTabletNode initial = genAlignedTablet(new String[] {"s0"}, rows, 0);
    for (int row = 0; row < rows; row++) {
      initial.getTimes()[row] = 6L * (row % size) + row / size;
    }
    insertAndMeasureArrayReservation(initial, Collections.singletonList(new int[] {0, rows}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    list.sort();
    InsertTabletNode suffix = genAlignedTablet(new String[] {"s1"}, 12, rows - 12);
    BitMap nulls = new BitMap(12);
    nulls.mark(1);
    nulls.mark(7);
    suffix.setBitMaps(new BitMap[] {nulls});
    TSStatus[] results = new TSStatus[12];
    results[2] = results[8] = new TSStatus(TSStatusCode.OUT_OF_TTL.getStatusCode());
    long before = list.getArrayRamSize();
    long reserved =
        measureArrayReservation(
            () ->
                processor.insertTablet(
                    suffix,
                    Collections.singletonList(new int[] {0, 12}),
                    results,
                    false,
                    new long[5]));
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertEquals(rows + 12, list.rowCount());
    Assert.assertNull(list.getValues().get(1).get(1));
    Assert.assertNull(list.getValues().get(1).get(2));
    assertTrue(list.isNullValue(list.getValueIndex(rows + 1), 1));
    assertTrue(list.isNullValue(list.getValueIndex(rows + 2), 1));
    assertEquals(11, list.getIntByValueIndex(list.getValueIndex(rows + 11), 1));
  }

  // A deleted suffix in a WAL snapshot must stay deleted when a later Tablet rewrites its time.
  // The newly written row must still be visible after replay.
  @Test
  public void alignedTabletReinsertsDeletedTimeAfterSnapshot() throws Exception {
    IMemTable memTable = new PrimitiveMemTable(database, "0");
    InsertTabletNode original = genAlignedTablet(new String[] {measurementId}, 2, 1);
    memTable.insertAlignedTablet(original, 0, 2, null);
    IDeviceID device = original.getDeviceID(0);
    assertEquals(
        1, memTable.delete(new TreeDeletionEntry(new MeasurementPath(device, "*"), 2, 2), true));
    IMemTable restored = roundTripAlignedMemTable(memTable);

    InsertTabletNode rewrite = genAlignedTablet(new String[] {measurementId}, 1, 2);
    ((int[]) rewrite.getColumns()[0])[0] = 99;
    restored.insertAlignedTablet(rewrite, 0, 1, null);
    restored.recalculateMemSizeFromTVLists();
    AlignedWritableMemChunk chunk =
        (AlignedWritableMemChunk)
            restored.getWritableMemChunk(device, AlignedPath.VECTOR_PLACEHOLDER);
    TsBlock block =
        chunk
            .getWorkingTVList()
            .buildTsBlock(2, Collections.singletonList(encoding), null, null, true);
    assertEquals(2, block.getPositionCount());
    assertEquals(2, block.getTimeByIndex(1));
    assertEquals(99, block.getColumn(0).getInt(1));
    assertEquals(3L * (Long.BYTES + Integer.BYTES) + 2L * Integer.BYTES, restored.memSize());
  }

  // The first null in an existing dense block allocates a bitmap even if the value array exists.
  // Splitting the same Tablet must not charge it twice, and an all-null new field stays lazy.
  @Test
  public void alignedTabletReservesExplicitNullBitmapsOnce() throws Exception {
    processor = newTestProcessor(filePath);
    String[] columns = {"s0", "s1"};
    insertAndMeasureArrayReservation(
        genAlignedTablet(columns, 10, 0), Collections.singletonList(new int[] {0, 10}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    long before = list.getArrayRamSize();
    InsertTabletNode tablet = genAlignedTablet(new String[] {"s0", "s1", "s2"}, 4, 10);
    BitMap someNulls = new BitMap(4);
    someNulls.mark(1);
    someNulls.mark(3);
    BitMap allNulls = new BitMap(4);
    allNulls.markAll();
    tablet.setBitMaps(new BitMap[] {someNulls, allNulls, allNulls});
    long reserved =
        insertAndMeasureArrayReservation(tablet, Arrays.asList(new int[] {0, 2}, new int[] {2, 4}));
    assertEquals(2 * AlignedTVList.bitmapRamCost(), reserved);
    assertEquals(reserved, list.getArrayRamSize() - before);
    assertTrue(list.isNullValue(11, 0));
    assertTrue(list.isNullValue(10, 1));
    Assert.assertNull(list.getValues().get(2).get(0));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // One failed row needs a bitmap in both an existing dense column and a newly populated block.
  @Test
  public void alignedTabletReservesFailedRowBitmaps() throws Exception {
    processor = newTestProcessor(filePath);
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    String[] columns = {"s0"};
    insertAndMeasureArrayReservation(
        genAlignedTablet(columns, blockSize - 2, 0),
        Collections.singletonList(new int[] {0, blockSize - 2}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    long before = list.getArrayRamSize();
    InsertTabletNode tablet = genAlignedTablet(columns, 4, blockSize - 2);
    TSStatus failure = new TSStatus(TSStatusCode.OUT_OF_TTL.getStatusCode());
    TSStatus[] results = {null, failure, failure, null};
    long reserved =
        measureArrayReservation(
            () ->
                processor.insertTablet(
                    tablet,
                    Collections.singletonList(new int[] {0, 4}),
                    results,
                    false,
                    new long[5]));
    assertEquals(
        AlignedTVList.NEW_BLOCK_BASE_BYTES
            + AlignedTVList.valueListArrayMemCost(dataType)
            + 2 * AlignedTVList.bitmapRamCost(),
        reserved);
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertTrue(list.isNullValue(blockSize - 1, 0));
    assertTrue(list.isNullValue(blockSize, 0));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // A sparse Tablet ending exactly on a block boundary leaves the next single row to close it.
  @Test
  public void alignedRowReservesOmittedTabletTails() throws Exception {
    checkSparseTabletFollowedByRows(false);
  }

  // The first row in a batch must reserve the previous Tablet's tails exactly once.
  @Test
  public void alignedRowsReserveOmittedTabletTails() throws Exception {
    checkSparseTabletFollowedByRows(true);
  }

  private void checkSparseTabletFollowedByRows(boolean batch) throws Exception {
    processor = newTestProcessor(filePath);
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    insertAndMeasureArrayReservation(
        genAlignedTablet(new String[] {"s0", "s1", "s2"}, 1, 0),
        Collections.singletonList(new int[] {0, 1}));
    insertAndMeasureArrayReservation(
        genAlignedTablet(new String[] {"s0"}, blockSize - 1, 1),
        Collections.singletonList(new int[] {0, blockSize - 1}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    long before = list.getArrayRamSize();
    long reserved =
        batch
            ? measureArrayReservation(() -> insertAlignedRows(blockSize, 2))
            : measureArrayReservation(
                () -> insertAlignedRow(processor, deviceId, blockSize, false));
    assertEquals(
        AlignedTVList.NEW_BLOCK_BASE_BYTES
            + AlignedTVList.valueListArrayMemCost(dataType)
            + 2 * AlignedTVList.bitmapRamCost(),
        reserved);
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertTrue(list.isNullValue(blockSize - 1, 1));
    assertTrue(list.isNullValue(blockSize - 1, 2));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // Adjacent devices can repeat the same sorted time range. Both must reuse it on the second field.
  @Test
  public void alignedTabletChecksOrderingWithinEachDevice() throws Exception {
    IMemTable table = new PrimitiveMemTable(database, "0");
    Binary first = new Binary("d1".getBytes(StandardCharsets.UTF_8));
    Binary second = new Binary("d2".getBytes(StandardCharsets.UTF_8));
    for (String field : Arrays.asList("s0", "s1")) {
      RelationalInsertTabletNode tablet =
          new RelationalInsertTabletNode(
              new PlanNodeId("multi-device"),
              new PartialPath("table1", false),
              true,
              new String[] {"id", field},
              new TSDataType[] {TSDataType.STRING, TSDataType.INT32},
              new MeasurementSchema[] {
                new MeasurementSchema("id", TSDataType.STRING),
                new MeasurementSchema(field, TSDataType.INT32)
              },
              new long[] {1, 2, 1, 2},
              null,
              new Object[] {new Binary[] {first, first, second, second}, new int[] {1, 2, 3, 4}},
              4,
              new TsTableColumnCategory[] {TsTableColumnCategory.TAG, TsTableColumnCategory.FIELD});
      table.insertAlignedTablet(tablet, 0, 4, null);
    }
    assertEquals(2, table.getMemTableMap().size());
    for (IWritableMemChunkGroup group : table.getMemTableMap().values()) {
      TVList list = group.getWritableMemChunk(AlignedPath.VECTOR_PLACEHOLDER).getWorkingTVList();
      assertTrue(list.isSorted());
      assertEquals(2, list.rowCount());
    }
    assertEquals(4L * (Long.BYTES + 3 * Integer.BYTES), table.memSize());
  }

  // Omitted columns remain implicit until a later write fills a gap or closes the block.
  @Test
  public void alignedTabletSparseAppendKeepsOmittedColumnsLazy() throws Exception {
    processor = newTestProcessor(filePath);
    String[] columns = new String[256];
    for (int i = 0; i < columns.length; i++) {
      columns[i] = "s" + i;
    }
    insertAndMeasureArrayReservation(
        genAlignedTablet(columns, 10, 0), Collections.singletonList(new int[] {0, 10}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    long before = list.getArrayRamSize();
    long reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(new String[] {"s0"}, 1, 10),
            Collections.singletonList(new int[] {0, 1}));

    assertEquals(0, reserved);
    assertEquals(before, list.getArrayRamSize());
    assertEquals(11, list.rowCount());
    Assert.assertFalse(list.isNullValue(10, 0));
    for (int column = 1; column < columns.length; column++) {
      assertEquals(9, list.getIntByValueIndex(9, column));
      assertTrue(list.isNullValue(10, column));
    }
    assertAlignedTvListRamCostMatchesActual(deviceId);

    reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(new String[] {"s1"}, 1, 11),
            Collections.singletonList(new int[] {0, 1}));
    assertEquals(AlignedTVList.bitmapRamCost(), reserved);
    assertEquals(reserved, list.getArrayRamSize() - before);
    assertTrue(list.isNullValue(10, 1));
    Assert.assertFalse(list.isNullValue(11, 1));

    before = list.getArrayRamSize();
    int remaining = PrimitiveArrayManager.ARRAY_SIZE - 12 + 1;
    reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(new String[] {"s1"}, remaining, 12),
            Collections.singletonList(new int[] {0, remaining}));
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertTrue(list.isNullValue(11, 0));
    assertTrue(list.isNullValue(PrimitiveArrayManager.ARRAY_SIZE - 1, columns.length - 1));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // An append would fit in the open s0 block. The matching suffix also needs the absent s0
  // array and a null bitmap in the previous block, both before the WAL entry is submitted.
  @Test
  public void alignedTabletReservesMissingSuffixBlock() throws Exception {
    processor = newTestProcessor(filePath);
    int size = PrimitiveArrayManager.ARRAY_SIZE;
    insertAndMeasureArrayReservation(
        genAlignedTablet(new String[] {"s1"}, size, 0),
        Collections.singletonList(new int[] {0, size}));
    insertAndMeasureArrayReservation(
        genAlignedTablet(new String[] {measurementId}, 10, size),
        Collections.singletonList(new int[] {0, 10}));
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    long before = list.getArrayRamSize();
    long reserved =
        insertAndMeasureArrayReservation(
            genAlignedTablet(new String[] {measurementId}, 15, size - 5),
            Collections.singletonList(new int[] {0, 15}));
    assertEquals(size + 10, list.rowCount());
    assertTrue(list.getArrayRamSize() > before);
    assertTrue(reserved >= list.getArrayRamSize() - before);
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // An out-of-order last row triggers the first sort. Even the partially filled last block
  // needs an index array before the list is handed over.
  @Test
  public void alignedTabletReservesFirstSortIndicesAtHandover() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    int threshold = 2 * blockSize + 2;
    config.setTVListSortThreshold(threshold);
    try {
      processor = newTestProcessor(filePath);
      String[] fields = {measurementId};
      insertAndMeasureArrayReservation(
          genAlignedTablet(fields, threshold - 1, 1),
          Collections.singletonList(new int[] {0, threshold - 1}));
      AlignedWritableMemChunk chunk = getAlignedMemChunk(deviceId);
      AlignedTVList list = chunk.getWorkingTVList();
      long before = list.getArrayRamSize();
      long reserved =
          insertAndMeasureArrayReservation(
              genAlignedTablet(fields, 1, 0), Collections.singletonList(new int[] {0, 1}));
      assertEquals(1, chunk.getSortedList().size());
      assertEquals(3L * blockSize * Integer.BYTES, reserved);
      assertEquals(list.getArrayRamSize() - before, reserved);
      assertAlignedTvListRamCostMatchesActual(deviceId);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // The first pending row breaks ordering, the second triggers handover, and the next two
  // start a fresh list. The index reservation belongs only to the first list.
  @Test
  public void alignedRowsReserveFirstSortIndicesOnce() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(4);
    try {
      processor = newTestProcessor(filePath);
      insertAlignedRows(10, 2);
      long reserved = measureArrayReservation(() -> insertAlignedRows(0, 4));
      long blockBytes = AlignedTVList.alignedTvListArrayMemCost(new TSDataType[] {dataType}, null);
      assertEquals(blockBytes + (long) PrimitiveArrayManager.ARRAY_SIZE * Integer.BYTES, reserved);
      assertEquals(1, getAlignedMemChunk(deviceId).getSortedList().size());
      assertAlignedTvListRamCostMatchesActual(deviceId);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // Matching the last timestamp makes the first range a possible overwrite, but its first
  // timestamp forces an append. Later ranges must not each reserve the old list's indices again.
  @Test
  public void alignedSplitTabletReservesExistingSortBlocksOnce() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    int threshold = 32 * blockSize;
    config.setTVListSortThreshold(threshold);
    try {
      processor = newTestProcessor(filePath);
      String[] fields = {measurementId};
      insertAndMeasureArrayReservation(
          genAlignedTablet(fields, threshold - 1, 0),
          Collections.singletonList(new int[] {0, threshold - 1}));
      AlignedWritableMemChunk chunk = getAlignedMemChunk(deviceId);
      AlignedTVList initial = chunk.getWorkingTVList();
      long before = initial.getArrayRamSize();
      InsertTabletNode tablet = genAlignedTablet(fields, 4, threshold - 3);
      tablet.getTimes()[0]--;
      long reserved =
          insertAndMeasureArrayReservation(
              tablet, Arrays.asList(new int[] {0, 2}, new int[] {2, 3}, new int[] {3, 4}));
      assertEquals(1, chunk.getSortedList().size());
      assertEquals(2, chunk.getWorkingTVList().rowCount());
      long growth = initial.getArrayRamSize() - before + chunk.getWorkingTVList().getArrayRamSize();
      assertTrue(reserved >= growth);
      assertTrue(reserved < 2L * threshold * Integer.BYTES);
      assertAlignedTvListRamCostMatchesActual(deviceId);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // An inversion inside an earlier Tablet range persists until a later range triggers sorting.
  // Once a query has already sorted a list, its existing index arrays must not be reserved again.
  @Test
  public void alignedTabletTracksSortIndicesAcrossRanges() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(4);
    try {
      processor = newTestProcessor(filePath);
      String[] fields = {measurementId};
      InsertTabletNode tablet = genAlignedTablet(fields, 4, 0);
      tablet.getTimes()[0] = 1;
      tablet.getTimes()[1] = 0;
      long reserved =
          insertAndMeasureArrayReservation(
              tablet, Arrays.asList(new int[] {0, 2}, new int[] {2, 4}));
      assertEquals(
          getAlignedMemChunk(deviceId).getSortedList().get(0).alignedTvListArrayMemCost(),
          reserved);

      insertAndMeasureArrayReservation(tablet, Collections.singletonList(new int[] {0, 2}));
      AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
      list.sort();
      Assert.assertNotNull(list.getIndices());
      assertEquals(
          0,
          insertAndMeasureArrayReservation(
              genAlignedTablet(fields, 2, -2), Collections.singletonList(new int[] {0, 2})));
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // A handover leaves no working arrays. Check the first single row and a batch spanning
  // two more handovers at WAL submission, before reconciliation can mask missing reservations.
  @Test
  public void alignedRowsReserveWorkingBlocksAcrossHandovers() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(2);
    try {
      processor = newTestProcessor(filePath);
      insertAlignedRow(processor, deviceId, 0, false);
      insertAlignedRow(processor, deviceId, 1, false);
      long blockBytes = AlignedTVList.alignedTvListArrayMemCost(new TSDataType[] {dataType}, null);
      assertEquals(
          blockBytes,
          measureArrayReservation(() -> insertAlignedRow(processor, deviceId, 2, false)));
      assertEquals(2 * blockBytes, measureArrayReservation(() -> insertAlignedRows(3, 4)));
      assertEquals(3, getAlignedMemChunk(deviceId).getSortedList().size());
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // At the split, s0 ends with a null and s1 starts with a null prefix in the same block.
  // Reserve both bitmaps along with the four value arrays.
  @Test
  public void alignedTabletReservesSparseArraysAcrossRanges() throws Exception {
    processor = newTestProcessor(filePath);
    int rowsPerRange = PrimitiveArrayManager.ARRAY_SIZE - 1;
    int rowCount = 2 * rowsPerRange + 1;
    String[] measurements = {"s0", "s1"};
    TSDataType[] dataTypes = {TSDataType.INT64, TSDataType.BOOLEAN};
    MeasurementSchema[] schemas = {
      new MeasurementSchema(measurements[0], dataTypes[0], encoding),
      new MeasurementSchema(measurements[1], dataTypes[1], encoding)
    };
    long[] times = new long[rowCount];
    long[] longValues = new long[rowCount];
    boolean[] booleanValues = new boolean[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = row;
      longValues[row] = row;
      booleanValues[row] = (row & 1) == 0;
    }
    InsertTabletNode tablet =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath(deviceId),
            true,
            measurements,
            dataTypes,
            schemas,
            times,
            null,
            new Object[] {longValues, booleanValues},
            rowCount);
    BitMap firstColumnNulls = new BitMap(rowCount);
    BitMap secondColumnNulls = new BitMap(rowCount);
    firstColumnNulls.markRange(rowsPerRange, 2);
    secondColumnNulls.markRange(0, rowsPerRange + 1);
    tablet.setBitMaps(new BitMap[] {firstColumnNulls, secondColumnNulls});

    // Skip one input row. The first value of s1 fills the last slot of block 0.
    List<int[]> ranges =
        Arrays.asList(new int[] {0, rowsPerRange}, new int[] {rowsPerRange + 1, rowCount});
    long reserved = insertAndMeasureArrayReservation(tablet, ranges);
    long blockBytes =
        AlignedTVList.alignedTvListArrayMemCostWithoutPrimitiveArrays(tablet.getDataTypes(), null);
    assertEquals(
        2 * blockBytes
            + 2 * AlignedTVList.valueListArrayMemCost(TSDataType.INT64)
            + 2 * AlignedTVList.valueListArrayMemCost(TSDataType.BOOLEAN)
            + 2 * AlignedTVList.bitmapRamCost(),
        reserved);
    assertEquals(
        2L * ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR),
        databaseInfo.getMemCost() - processor.getWorkMemTable().getTVListsRamCost());
    AlignedTVList list = getAlignedMemChunk(deviceId).getWorkingTVList();
    assertEquals(2 * rowsPerRange, list.rowCount());
    Assert.assertNotNull(list.getValues().get(1).get(0));
    Assert.assertNotNull(list.getValues().get(1).get(1));
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // Two ranges share the new s1 array, its null-prefix bitmap and its metadata charge.
  @Test
  public void alignedTabletReservesSharedValueBlockOnlyOnce() throws Exception {
    processor = newTestProcessor(filePath);
    insertAlignedRow(processor, deviceId, 0, false);
    InsertTabletNode tablet = genAlignedTablet(new String[] {"s0", "s1"}, 4, 1);
    long metadataBytesBefore = getTsFileMetadataBytes();
    long reserved =
        insertAndMeasureArrayReservation(tablet, Arrays.asList(new int[] {0, 2}, new int[] {2, 4}));
    // The open block already contains s0. Both ranges populate the same new s1 array.
    assertEquals(
        AlignedTVList.valueListArrayMemCost(dataType) + AlignedTVList.bitmapRamCost(), reserved);
    assertEquals(
        metadataBytesBefore
            + ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR),
        getTsFileMetadataBytes());
    assertEquals(5, getAlignedMemChunk(deviceId).getWorkingTVList().rowCount());
    assertAlignedTvListRamCostMatchesActual(deviceId);
  }

  // Two rows have already moved to the sorted list. The next Tablet must reserve the first
  // timestamp and value arrays of the empty working list before WAL submission.
  @Test
  public void alignedTabletReservesWorkingBlockAfterSortedListHandover() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(2);
    try {
      processor = newTestProcessor(filePath + ".sorted-list-reservation");
      insertAlignedRow(processor, deviceId, 0, false);
      insertAlignedRow(processor, deviceId, 1, false);

      AlignedWritableMemChunk alignedMemChunk = getAlignedMemChunk(deviceId);
      assertEquals(2, alignedMemChunk.getSortedList().get(0).rowCount());
      assertEquals(0, alignedMemChunk.getWorkingTVList().rowCount());

      long reserved =
          insertAndMeasureArrayReservation(
              genAlignedTablet(new String[] {measurementId}, 1, 2),
              Collections.singletonList(new int[] {0, 1}));
      long blockBytes =
          AlignedTVList.alignedTvListArrayMemCostWithoutPrimitiveArrays(
              new TSDataType[] {dataType}, null);
      assertEquals(blockBytes + AlignedTVList.valueListArrayMemCost(dataType), reserved);
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  // A range that reaches the sort threshold hands off its block. Even block zero of the next
  // range needs fresh arrays, both for a new device and for an initially populated working list.
  @Test
  public void alignedTabletReservesFreshArraysAcrossRangeHandovers() throws Exception {
    int originalThreshold = config.getTvListSortThreshold();
    config.setTVListSortThreshold(2);
    try {
      processor = newTestProcessor(filePath);
      long blockBytes = AlignedTVList.alignedTvListArrayMemCost(new TSDataType[] {dataType}, null);
      long reserved =
          insertAndMeasureArrayReservation(
              genAlignedTablet(new String[] {measurementId}, 3, 0),
              Arrays.asList(new int[] {0, 2}, new int[] {2, 3}));
      AlignedWritableMemChunk chunk = getAlignedMemChunk(deviceId);
      assertEquals(1, chunk.getSortedList().size());
      assertEquals(1, chunk.getWorkingTVList().rowCount());
      assertEquals(2 * blockBytes, reserved);

      // The first range now fills an existing block. Only the second needs new arrays.
      long metadataBytes = getTsFileMetadataBytes();
      reserved =
          insertAndMeasureArrayReservation(
              genAlignedTablet(new String[] {measurementId}, 2, 3),
              Arrays.asList(new int[] {0, 1}, new int[] {1, 2}));
      assertEquals(2, chunk.getSortedList().size());
      assertEquals(1, chunk.getWorkingTVList().rowCount());
      assertEquals(blockBytes, reserved);
      assertEquals(metadataBytes, getTsFileMetadataBytes());
    } finally {
      config.setTVListSortThreshold(originalThreshold);
    }
  }

  private long getTsFileMetadataBytes() {
    return databaseInfo.getWriteMemoryManager().getMemoryBlocks().stream()
        .filter(block -> block.getCategory() == WriteMemoryBlock.Category.TSFILE_METADATA)
        .mapToLong(WriteMemoryBlock::getUsedMemoryInBytes)
        .sum();
  }

  private void insertAlignedRows(long start, int count) throws Exception {
    InsertRowsNode rows = new InsertRowsNode(new PlanNodeId("rows"));
    rows.setAligned(true);
    for (int i = 0; i < count; i++) {
      TSRecord record = new TSRecord(deviceId, start + i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
      InsertRowNode row = buildInsertRowNodeByTSRecord(record);
      row.setAligned(true);
      rows.addOneInsertRowNode(row, i);
    }
    processor.insertRows(rows, new long[5]);
  }

  private long insertAndMeasureArrayReservation(InsertTabletNode tablet, List<int[]> ranges)
      throws Exception {
    return measureArrayReservation(
        () ->
            processor.insertTablet(
                tablet, ranges, new TSStatus[tablet.getRowCount()], true, new long[5]));
  }

  @FunctionalInterface
  private interface WriteAction {
    void run() throws Exception;
  }

  private long measureArrayReservation(WriteAction write) throws Exception {
    Field field = TsFileProcessor.class.getDeclaredField("walNode");
    field.setAccessible(true);
    Object originalWal = field.get(processor);
    AtomicLong arrayBytes = new AtomicLong();
    field.set(
        processor,
        new WALFakeNode(AbstractResultListener.Status.SUCCESS, null) {
          @Override
          public WALFlushListener log(long memTableId, InsertRowNode node) {
            arrayBytes.set(
                processor.getWorkMemTable().getArrayMemoryBlock().getUsedMemoryInBytes());
            return super.log(memTableId, node);
          }

          @Override
          public WALFlushListener log(long memTableId, InsertRowsNode node) {
            arrayBytes.set(
                processor.getWorkMemTable().getArrayMemoryBlock().getUsedMemoryInBytes());
            return super.log(memTableId, node);
          }

          @Override
          public WALFlushListener log(
              long memTableId, InsertTabletNode node, List<int[]> rangeList) {
            // Admission has completed, but the post-write correction has not run yet.
            arrayBytes.set(
                processor.getWorkMemTable().getArrayMemoryBlock().getUsedMemoryInBytes());
            return super.log(memTableId, node, rangeList);
          }
        });
    try {
      long before =
          processor.getWorkMemTable() == null
              ? 0
              : processor.getWorkMemTable().getArrayMemoryBlock().getUsedMemoryInBytes();
      write.run();
      return arrayBytes.get() - before;
    } finally {
      field.set(processor, originalWal);
    }
  }

  // Disjoint Tablet columns first populate identical timestamps, then later time ranges. In-place
  // writes must charge newly introduced fields while reusing each row's time/index charge.
  @Test
  public void alignedTabletReusesDeviceRangesAcrossWriteStages()
      throws IOException, WriteProcessException, IllegalPathException {
    processor = newTestProcessor(filePath + ".device-range-reuse");
    final AtomicInteger splitCalls = new AtomicInteger();
    final int rowCount = 4;
    final List<int[]> rangeList =
        Arrays.asList(new int[] {0, rowCount / 2}, new int[] {rowCount / 2, rowCount});

    processor.insertTablet(
        genCountingAlignedTablet(new String[] {"s0"}, rowCount, 0, splitCalls),
        rangeList,
        new TSStatus[rowCount],
        true,
        new long[5]);

    Assert.assertEquals(rangeList.size(), splitCalls.get());
  }

  // Alternating column groups fill the same suffix without materializing temporary null tails.
  // Once both groups have values, later rounds must reuse the arrays and their containers.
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
    processor.insertTablet(
        genInsertTableNode(0, true),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    IMemTable memTable = processor.getWorkMemTable();
    // The cost follows the value and bitmap containers as the device grows.
    Assert.assertEquals(1909168, memTable.getTVListsRamCost());
    processor.insertTablet(
        genInsertTableNodeFors3000ToS6000(0, true),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    long bothGroupsRamCost = 3817544;
    Assert.assertEquals(bothGroupsRamCost, memTable.getTVListsRamCost());
    for (int startTime = 100; startTime <= 300; startTime += 100) {
      processor.insertTablet(
          genInsertTableNode(startTime, true),
          Collections.singletonList(new int[] {0, 10}),
          new TSStatus[10],
          true,
          new long[5]);
      Assert.assertEquals(bothGroupsRamCost, memTable.getTVListsRamCost());
      processor.insertTablet(
          genInsertTableNodeFors3000ToS6000(startTime, true),
          Collections.singletonList(new int[] {0, 10}),
          new TSStatus[10],
          true,
          new long[5]);
      Assert.assertEquals(bothGroupsRamCost, memTable.getTVListsRamCost());
    }

    Assert.assertEquals(240000, memTable.getTotalPointsNum());
    Assert.assertEquals(1920480, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    }
    Assert.assertEquals(bothGroupsRamCost + 1616, memTable.getTVListsRamCost());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, "s1", String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    }
    Assert.assertEquals(bothGroupsRamCost + 2 * 1616, memTable.getTVListsRamCost());
    Assert.assertEquals(240200, memTable.getTotalPointsNum());
    Assert.assertEquals(1922880, memTable.memSize());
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
    processor.insertTablet(
        genInsertTableNode(0, false),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    IMemTable memTable = processor.getWorkMemTable();
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    processor.insertTablet(
        genInsertTableNode(100, false),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    processor.insertTablet(
        genInsertTableNode(200, false),
        Collections.singletonList(new int[] {0, 10}),
        new TSStatus[10],
        true,
        new long[5]);
    Assert.assertEquals(3192000, memTable.getTVListsRamCost());
    Assert.assertEquals(90000, memTable.getTotalPointsNum());
    Assert.assertEquals(1440000, memTable.memSize());
    // Test records
    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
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
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor1.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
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
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      insertRowsNode.addOneInsertRowNode(buildInsertRowNodeByTSRecord(record), i - 1);
    }
    processor2.insertRows(insertRowsNode, new long[5]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // insert more rows by insertRow
    TSRecord record = new TSRecord(deviceId, 101);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode1 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode1, new long[5]);
    record = new TSRecord(deviceId, 101);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode2 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode2, new long[5]);
    record = new TSRecord(deviceId, 102);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode3 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode3, new long[5]);
    record = new TSRecord("root.vehicle.d2", 102);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode4 = buildInsertRowNodeByTSRecord(record);
    processor1.insert(insertRowNode4, new long[5]);

    // insert more rows by insertRows
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    insertRowsNode.addOneInsertRowNode(insertRowNode2, 1);
    insertRowsNode.addOneInsertRowNode(insertRowNode3, 2);
    insertRowsNode.addOneInsertRowNode(insertRowNode4, 3);
    processor2.insertRows(insertRowsNode, new long[5]);

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // Insert rows with all column null
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowNode1.setDataTypes(new TSDataType[1]);
    insertRowNode1.setMeasurements(new String[1]);
    insertRowNode1.setValues(new String[1]);
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    processor2.insertRows(insertRowsNode, new long[5]);

    processor1.insert(insertRowNode1, new long[5]);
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
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      processor1.insert(node, new long[5]);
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
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insertRows(insertRowsNode, new long[5]);
    IMemTable memTable2 = processor2.getWorkMemTable();

    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());

    // insert more rows by insertRow
    TSRecord record = new TSRecord(deviceId, 101);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode1 = buildInsertRowNodeByTSRecord(record);
    insertRowNode1.setAligned(true);
    processor1.insert(insertRowNode1, new long[5]);
    record = new TSRecord(deviceId, 101);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode2 = buildInsertRowNodeByTSRecord(record);
    insertRowNode2.setAligned(true);
    processor1.insert(insertRowNode2, new long[5]);
    record = new TSRecord(deviceId, 102);
    record.addTuple(DataPoint.getDataPoint(dataType, "s99", "1"));
    InsertRowNode insertRowNode3 = buildInsertRowNodeByTSRecord(record);
    insertRowNode3.setAligned(true);
    processor1.insert(insertRowNode3, new long[5]);
    record = new TSRecord("root.vehicle.d2", 102);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, "1"));
    InsertRowNode insertRowNode4 = buildInsertRowNodeByTSRecord(record);
    insertRowNode4.setAligned(true);
    processor1.insert(insertRowNode4, new long[5]);

    // insert more rows by insertRows
    insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    insertRowsNode.setAligned(true);
    insertRowsNode.addOneInsertRowNode(insertRowNode1, 0);
    insertRowsNode.addOneInsertRowNode(insertRowNode2, 1);
    insertRowsNode.addOneInsertRowNode(insertRowNode3, 2);
    insertRowsNode.addOneInsertRowNode(insertRowNode4, 3);
    processor2.insertRows(insertRowsNode, new long[5]);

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
    processor2.insertRows(insertRowsNode, new long[5]);

    processor1.insert(insertRowNode1, new long[5]);
    Assert.assertEquals(memTable1.getTVListsRamCost(), memTable2.getTVListsRamCost());
    Assert.assertEquals(memTable1.getTotalPointsNum(), memTable2.getTotalPointsNum());
    Assert.assertEquals(memTable1.memSize(), memTable2.memSize());
  }

  @Test
  public void testAlignedSparseRowDoesNotChargeUnallocatedPrimitiveArrayOnNewBlock()
      throws IOException, WriteProcessException, IllegalPathException {
    processor = newTestProcessor(filePath);
    String sparseDevice = deviceId + ".sparse";
    String denseDevice = deviceId + ".dense";
    for (int i = 0; i < PrimitiveArrayManager.ARRAY_SIZE; i++) {
      insertAlignedRow(processor, sparseDevice, i, true);
      insertAlignedRow(processor, denseDevice, i, true);
    }

    IMemTable memTable = processor.getWorkMemTable();
    long ramCostBeforeSparseRow = memTable.getTVListsRamCost();
    insertAlignedRow(processor, sparseDevice, PrimitiveArrayManager.ARRAY_SIZE, false);
    long sparseRowRamIncrement = memTable.getTVListsRamCost() - ramCostBeforeSparseRow;

    long ramCostBeforeDenseRow = memTable.getTVListsRamCost();
    insertAlignedRow(processor, denseDevice, PrimitiveArrayManager.ARRAY_SIZE, true);
    long denseRowRamIncrement = memTable.getTVListsRamCost() - ramCostBeforeDenseRow;

    // Both rows advance the same block (identical container growth), so the difference is only the
    // dense row's materialized value array payload+header, not its slot reference.
    Assert.assertEquals(
        AlignedTVList.primitiveArrayMemCost(dataType),
        denseRowRamIncrement - sparseRowRamIncrement);
  }

  @Test
  public void testAlignedRamCostIgnoresRelationalNonFieldAndNullFieldColumns()
      throws IllegalPathException, WriteProcessException, IOException {
    TsFileProcessor relationalProcessor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo relationalInfo = new TsFileProcessorInfo(databaseInfo);
    relationalProcessor.setTsFileProcessorInfo(relationalInfo);
    this.databaseInfo.initTsFileProcessorInfo(relationalProcessor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, relationalProcessor);

    RelationalInsertRowNode relationalNode =
        new RelationalInsertRowNode(
            new PlanNodeId("relational"),
            new PartialPath("table1", false),
            true,
            new String[] {"tag1", "attr1", "s1", "s2"},
            new TSDataType[] {TSDataType.TEXT, TSDataType.TEXT, TSDataType.INT32, TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema("tag1", TSDataType.TEXT),
              new MeasurementSchema("attr1", TSDataType.TEXT),
              new MeasurementSchema("s1", TSDataType.INT32),
              new MeasurementSchema("s2", TSDataType.INT64)
            },
            1L,
            new Object[] {
              new Binary("tag-value".getBytes(StandardCharsets.UTF_8)),
              new Binary("attr-value".getBytes(StandardCharsets.UTF_8)),
              1,
              null
            },
            false,
            new TsTableColumnCategory[] {
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.ATTRIBUTE,
              TsTableColumnCategory.FIELD,
              TsTableColumnCategory.FIELD
            });
    relationalProcessor.insert(relationalNode, new long[5]);

    TsFileProcessor fieldOnlyProcessor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo fieldOnlyInfo = new TsFileProcessorInfo(databaseInfo);
    fieldOnlyProcessor.setTsFileProcessorInfo(fieldOnlyInfo);
    this.databaseInfo.initTsFileProcessorInfo(fieldOnlyProcessor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, fieldOnlyProcessor);

    InsertRowNode fieldOnlyNode =
        new InsertRowNode(
            new PlanNodeId("field-only"),
            new PartialPath(deviceId),
            true,
            new String[] {"s1", "s2"},
            new TSDataType[] {TSDataType.INT32, TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema("s1", TSDataType.INT32),
              new MeasurementSchema("s2", TSDataType.INT64)
            },
            1L,
            new Object[] {1, null},
            false);
    fieldOnlyProcessor.insert(fieldOnlyNode, new long[5]);

    IMemTable relationalMemTable = relationalProcessor.getWorkMemTable();
    IMemTable fieldOnlyMemTable = fieldOnlyProcessor.getWorkMemTable();
    Assert.assertEquals(
        fieldOnlyMemTable.getTVListsRamCost(), relationalMemTable.getTVListsRamCost());
    Assert.assertEquals(fieldOnlyInfo.getMemCost(), relationalInfo.getMemCost());
    Assert.assertEquals(fieldOnlyMemTable.memSize(), relationalMemTable.memSize());
    Assert.assertEquals(1, relationalMemTable.getTotalPointsNum());
    Assert.assertEquals(1, relationalMemTable.getSeriesNumber());
  }

  @Test
  public void testNonAlignedRamCostIgnoresRelationalNonFieldAndNullFieldColumns()
      throws IllegalPathException, WriteProcessException, IOException {
    TsFileProcessor relationalProcessor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo relationalInfo = new TsFileProcessorInfo(databaseInfo);
    relationalProcessor.setTsFileProcessorInfo(relationalInfo);
    this.databaseInfo.initTsFileProcessorInfo(relationalProcessor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, relationalProcessor);

    RelationalInsertRowNode relationalNode =
        new RelationalInsertRowNode(
            new PlanNodeId("relational"),
            new PartialPath("table1", false),
            false,
            new String[] {"tag1", "attr1", "s1", "s2"},
            new TSDataType[] {TSDataType.TEXT, TSDataType.TEXT, TSDataType.INT32, TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema("tag1", TSDataType.TEXT),
              new MeasurementSchema("attr1", TSDataType.TEXT),
              new MeasurementSchema("s1", TSDataType.INT32),
              new MeasurementSchema("s2", TSDataType.INT64)
            },
            1L,
            new Object[] {
              new Binary("tag-value".getBytes(StandardCharsets.UTF_8)),
              new Binary("attr-value".getBytes(StandardCharsets.UTF_8)),
              1,
              null
            },
            false,
            new TsTableColumnCategory[] {
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.ATTRIBUTE,
              TsTableColumnCategory.FIELD,
              TsTableColumnCategory.FIELD
            });
    relationalProcessor.insert(relationalNode, new long[5]);

    TsFileProcessor fieldOnlyProcessor =
        new TsFileProcessor(
            database,
            SystemFileFactory.INSTANCE.getFile(filePath),
            databaseInfo,
            this::closeTsFileProcessor,
            (tsFileProcessor, updateMap, systemFlushTime) -> {},
            true);
    TsFileProcessorInfo fieldOnlyInfo = new TsFileProcessorInfo(databaseInfo);
    fieldOnlyProcessor.setTsFileProcessorInfo(fieldOnlyInfo);
    this.databaseInfo.initTsFileProcessorInfo(fieldOnlyProcessor);
    SystemInfo.getInstance().reportDatabaseStatus(databaseInfo, fieldOnlyProcessor);

    InsertRowNode fieldOnlyNode =
        new InsertRowNode(
            new PlanNodeId("field-only"),
            new PartialPath(deviceId),
            false,
            new String[] {"s1", "s2"},
            new TSDataType[] {TSDataType.INT32, TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema("s1", TSDataType.INT32),
              new MeasurementSchema("s2", TSDataType.INT64)
            },
            1L,
            new Object[] {1, null},
            false);
    fieldOnlyProcessor.insert(fieldOnlyNode, new long[5]);

    IMemTable relationalMemTable = relationalProcessor.getWorkMemTable();
    IMemTable fieldOnlyMemTable = fieldOnlyProcessor.getWorkMemTable();
    Assert.assertEquals(
        fieldOnlyMemTable.getTVListsRamCost(), relationalMemTable.getTVListsRamCost());
    Assert.assertEquals(fieldOnlyInfo.getMemCost(), relationalInfo.getMemCost());
    Assert.assertEquals(fieldOnlyMemTable.memSize(), relationalMemTable.memSize());
    Assert.assertEquals(1, relationalMemTable.getTotalPointsNum());
    Assert.assertEquals(1, relationalMemTable.getSeriesNumber());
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
      TSRecord record = new TSRecord(i <= 50 ? deviceId : "root.vehicle.d2", i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      if (i <= 50) {
        node.setAligned(true);
      }
      processor1.insert(node, new long[5]);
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
      TSRecord record = new TSRecord(i <= 50 ? deviceId : "root.vehicle.d2", i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      if (i <= 50) {
        node.setAligned(true);
      }
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insertRows(insertRowsNode, new long[5]);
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
      TSRecord record = new TSRecord(i <= 50 ? deviceId : "root.vehicle.d2", i);
      record.addTuple(DataPoint.getDataPoint(dataType, "s" + i, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      if (i <= 50) {
        node.setAligned(true);
      }
      processor1.insert(node, new long[5]);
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
      TSRecord record = new TSRecord(i <= 50 ? deviceId : "root.vehicle.d2", i);
      record.addTuple(DataPoint.getDataPoint(dataType, "s" + i, String.valueOf(i)));
      InsertRowNode node = buildInsertRowNodeByTSRecord(record);
      node.setAligned(true);
      if (i <= 50) {
        node.setAligned(true);
      }
      insertRowsNode.addOneInsertRowNode(node, i - 1);
    }
    processor2.insertRows(insertRowsNode, new long[5]);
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

    NonAlignedFullPath fullPath =
        new NonAlignedFullPath(
            IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId),
            new MeasurementSchema(
                measurementId, dataType, encoding, CompressionType.UNCOMPRESSED, props));
    processor.query(Collections.singletonList(fullPath), context, tsfileResourcesForQuery, null);
    assertTrue(tsfileResourcesForQuery.isEmpty());

    for (int i = 1; i <= 100; i++) {
      TSRecord record = new TSRecord(deviceId, i);
      record.addTuple(DataPoint.getDataPoint(dataType, measurementId, String.valueOf(i)));
      processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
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
    processor.syncClose();

    assertTrue(processor.getTsFileResource().isClosed());
  }

  @Test
  public void testWriteMemoryCategoriesAndClose() throws Exception {
    processor = newTestProcessor(filePath);
    TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, "text", "payload"));
    processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]);
    IMemTable memTable = processor.getWorkMemTable();
    assertTrue(memTable.getArrayMemoryBlock().getUsedMemoryInBytes() > 0);
    assertTrue(memTable.getBinaryMemoryBlock().getUsedMemoryInBytes() > 0);
    long metadataBytes =
        databaseInfo.getWriteMemoryManager().getMemoryBlocks().stream()
            .filter(b -> b.getCategory() == WriteMemoryBlock.Category.TSFILE_METADATA)
            .mapToLong(WriteMemoryBlock::getUsedMemoryInBytes)
            .sum();
    assertTrue(metadataBytes > 0);
    assertEquals(memTable.getTVListsRamCost() + metadataBytes, databaseInfo.getMemCost());
    processor.syncClose();
    assertEquals(0, databaseInfo.getMemCost());
    assertTrue(databaseInfo.getWriteMemoryManager().getMemoryBlocks().isEmpty());
  }

  @Test
  public void testWalFailureRollsBackRowMixedRowsAndSplitTablet() throws Exception {
    processor = newTestProcessor(filePath);
    insertAlignedRow(processor, deviceId, 0, false);
    IMemTable memTable = processor.getWorkMemTable();
    long regionBefore = databaseInfo.getMemCost();
    long ramBefore = memTable.getTVListsRamCost();
    long logicalBefore = memTable.memSize();
    long structureBefore = memTable.getStructureMemoryBlock().getUsedMemoryInBytes();
    assertTrue(structureBefore > 0);
    Field field = TsFileProcessor.class.getDeclaredField("walNode");
    field.setAccessible(true);
    Object originalWal = field.get(processor);
    field.set(
        processor,
        new WALFakeNode(
            AbstractResultListener.Status.FAILURE, new IOException("injected WAL failure")));
    try {
      TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, "text", "payload"));
      InsertRowNode row = buildInsertRowNodeByTSRecord(record);
      row.setAligned(true);
      Assert.assertThrows(WriteProcessException.class, () -> processor.insert(row, new long[5]));
      assertMemoryUnchanged(regionBefore, ramBefore, logicalBefore);
      assertEquals(structureBefore, memTable.getStructureMemoryBlock().getUsedMemoryInBytes());

      InsertRowsNode rows = new InsertRowsNode(new PlanNodeId("mixed"));
      rows.addOneInsertRowNode(row, 0);
      TSRecord nonAligned = new TSRecord("root.vehicle.other", 1);
      nonAligned.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, "text", "payload"));
      rows.addOneInsertRowNode(buildInsertRowNodeByTSRecord(nonAligned), 1);
      Assert.assertThrows(
          WriteProcessException.class, () -> processor.insertRows(rows, new long[5]));
      assertMemoryUnchanged(regionBefore, ramBefore, logicalBefore);
      assertEquals(structureBefore, memTable.getStructureMemoryBlock().getUsedMemoryInBytes());

      InsertTabletNode tablet = genSingleMeasurementTablet(10, true);
      TSStatus[] results = new TSStatus[10];
      Assert.assertThrows(
          WriteProcessException.class,
          () ->
              processor.insertTablet(
                  tablet,
                  Arrays.asList(new int[] {0, 5}, new int[] {5, 10}),
                  results,
                  true,
                  new long[5]));
      assertMemoryUnchanged(regionBefore, ramBefore, logicalBefore);
      assertEquals(structureBefore, memTable.getStructureMemoryBlock().getUsedMemoryInBytes());
    } finally {
      field.set(processor, originalWal);
      processor.syncClose();
    }
  }

  @Test
  public void testRejectionRollsBackAllMemoryReservations() throws Exception {
    processor = newTestProcessor(filePath);
    int originalWait = config.getMaxWaitingTimeWhenInsertBlocked();
    int originalPeriod = config.getCheckPeriodWhenInsertBlocked();
    // Keep selection empty so rejection cannot launch an asynchronous flush in this test.
    databaseInfo.getAllReportedTsp().clear();
    try (WriteMemoryBlock pressure =
        databaseInfo
            .getWriteMemoryManager()
            .createBlock("pressure", WriteMemoryBlock.Category.TSFILE_METADATA)) {
      pressure.add((long) SystemInfo.getInstance().getRejectThreshold() + 1);
      long before = databaseInfo.getMemCost();
      databaseInfo.setNeedToReportToSystem(true);
      config.setMaxWaitingTimeWhenInsertBlocked(0);
      config.setCheckPeriodWhenInsertBlocked(1);
      TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, "text", "payload"));
      Assert.assertThrows(
          WriteProcessRejectException.class,
          () -> processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]));
      assertMemoryUnchanged(before, 0, 0);
      assertEquals(before, SystemInfo.getInstance().getTotalMemTableSize());
    } finally {
      config.setMaxWaitingTimeWhenInsertBlocked(originalWait);
      config.setCheckPeriodWhenInsertBlocked(originalPeriod);
      SystemInfo.getInstance().resetDatabaseStatus(databaseInfo);
      processor.putMemTableBackAndClose();
    }
    assertEquals(0, databaseInfo.getMemCost());
    assertTrue(databaseInfo.getWriteMemoryManager().getMemoryBlocks().isEmpty());
  }

  // Under memory rejection, avoid flushing a peer processor whose partition watermark can affect
  // this write.
  @Test
  public void testMemoryPressureDoesNotFlushAnotherProcessorInSameTimePartition() throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    processor = newTestProcessor(filePath);
    final long timePartitionId = 10;
    processor.setTimeRangeId(timePartitionId);

    final TsFileProcessor samePartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor otherPartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final IMemTable samePartitionMemTable = Mockito.mock(IMemTable.class);
    final IMemTable otherPartitionMemTable = Mockito.mock(IMemTable.class);
    Mockito.when(samePartitionProcessor.getTimeRangeId()).thenReturn(timePartitionId);
    Mockito.when(otherPartitionProcessor.getTimeRangeId()).thenReturn(timePartitionId + 1);
    Mockito.when(samePartitionProcessor.isSameTimePartition(processor)).thenReturn(true);
    Mockito.when(otherPartitionProcessor.isSameTimePartition(processor)).thenReturn(false);
    Mockito.when(samePartitionProcessor.getWorkMemTable()).thenReturn(samePartitionMemTable);
    Mockito.when(otherPartitionProcessor.getWorkMemTable()).thenReturn(otherPartitionMemTable);
    Mockito.when(samePartitionProcessor.getWorkMemTableRamCost()).thenReturn(1L);
    Mockito.when(otherPartitionProcessor.getWorkMemTableRamCost()).thenReturn(1L);
    Mockito.when(samePartitionProcessor.trySelectWorkMemTableForFlush(samePartitionMemTable))
        .thenReturn(new TsFileProcessor.MemTableFlushSelection(1L, true));
    Mockito.when(otherPartitionProcessor.trySelectWorkMemTableForFlush(otherPartitionMemTable))
        .thenReturn(new TsFileProcessor.MemTableFlushSelection(1L, true));
    Mockito.when(samePartitionMemTable.shouldFlush()).thenReturn(true);
    Mockito.when(otherPartitionMemTable.shouldFlush()).thenReturn(true);
    databaseInfo.getAllReportedTsp().clear();
    databaseInfo.getAllReportedTsp().add(samePartitionProcessor);
    databaseInfo.getAllReportedTsp().add(otherPartitionProcessor);

    final int originalWait = config.getMaxWaitingTimeWhenInsertBlocked();
    final int originalPeriod = config.getCheckPeriodWhenInsertBlocked();
    try (WriteMemoryBlock pressure =
        databaseInfo
            .getWriteMemoryManager()
            .createBlock("pressure", WriteMemoryBlock.Category.TSFILE_METADATA)) {
      pressure.add((long) SystemInfo.getInstance().getRejectThreshold() + 1);
      databaseInfo.setNeedToReportToSystem(true);
      config.setMaxWaitingTimeWhenInsertBlocked(0);
      config.setCheckPeriodWhenInsertBlocked(1);

      final TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(TSDataType.TEXT, "text", "payload"));
      Assert.assertThrows(
          WriteProcessRejectException.class,
          () -> processor.insert(buildInsertRowNodeByTSRecord(record), new long[5]));

      Mockito.verify(samePartitionProcessor, Mockito.never()).submitAFlushTask();
      Mockito.verify(otherPartitionProcessor, Mockito.atLeastOnce()).submitAFlushTask();
    } finally {
      config.setMaxWaitingTimeWhenInsertBlocked(originalWait);
      config.setCheckPeriodWhenInsertBlocked(originalPeriod);
      SystemInfo.getInstance().resetDatabaseStatus(databaseInfo);
      processor.putMemTableBackAndClose();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  @Test
  public void testZeroMemoryIncrementStillChecksPressure() throws Exception {
    processor = newTestProcessor(filePath);
    TSRecord first = new TSRecord(deviceId, 0);
    first.addTuple(DataPoint.getDataPoint(TSDataType.INT64, "s1", "1"));
    processor.insert(buildInsertRowNodeByTSRecord(first), new long[5]);
    IMemTable memTable = processor.getWorkMemTable();
    long ramBefore = memTable.getTVListsRamCost();
    long logicalBefore = memTable.memSize();
    int originalWait = config.getMaxWaitingTimeWhenInsertBlocked();
    int originalPeriod = config.getCheckPeriodWhenInsertBlocked();
    databaseInfo.getAllReportedTsp().clear();
    try (WriteMemoryBlock pressure =
        databaseInfo
            .getWriteMemoryManager()
            .createBlock("pressure", WriteMemoryBlock.Category.TSFILE_METADATA)) {
      pressure.add((long) SystemInfo.getInstance().getRejectThreshold() + 1);
      long before = databaseInfo.getMemCost();
      databaseInfo.setNeedToReportToSystem(true);
      config.setMaxWaitingTimeWhenInsertBlocked(0);
      config.setCheckPeriodWhenInsertBlocked(1);
      // The next numeric row reuses both its value/timestamp arrays and its metadata.
      TSRecord next = new TSRecord(deviceId, 1);
      next.addTuple(DataPoint.getDataPoint(TSDataType.INT64, "s1", "2"));
      Assert.assertThrows(
          WriteProcessRejectException.class,
          () -> processor.insert(buildInsertRowNodeByTSRecord(next), new long[5]));
      assertMemoryUnchanged(before, ramBefore, logicalBefore);
      assertEquals(1, memTable.getTotalPointsNum());
    } finally {
      config.setMaxWaitingTimeWhenInsertBlocked(originalWait);
      config.setCheckPeriodWhenInsertBlocked(originalPeriod);
      SystemInfo.getInstance().resetDatabaseStatus(databaseInfo);
      processor.putMemTableBackAndClose();
    }
    assertEquals(0, databaseInfo.getMemCost());
  }

  private void assertMemoryUnchanged(long regionBytes, long ramBytes, long logicalBytes) {
    assertEquals(regionBytes, databaseInfo.getMemCost());
    assertEquals(ramBytes, processor.getWorkMemTable().getTVListsRamCost());
    assertEquals(logicalBytes, processor.getWorkMemTable().memSize());
    for (WriteMemoryBlock block : databaseInfo.getWriteMemoryManager().getMemoryBlocks()) {
      assertEquals(0, block.getReservedMemoryInBytes());
    }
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

  private void insertAlignedRow(
      TsFileProcessor targetProcessor,
      String targetDevice,
      long timestamp,
      boolean writeSecondColumn)
      throws IllegalPathException, WriteProcessException {
    TSRecord record = new TSRecord(targetDevice, timestamp);
    record.addTuple(DataPoint.getDataPoint(dataType, measurementId, Long.toString(timestamp)));
    if (writeSecondColumn) {
      record.addTuple(DataPoint.getDataPoint(dataType, "s1", Long.toString(timestamp)));
    }
    InsertRowNode node = buildInsertRowNodeByTSRecord(record);
    node.setAligned(true);
    targetProcessor.insert(node, new long[5]);
  }

  private AlignedWritableMemChunk getAlignedMemChunk(String targetDevice) {
    IWritableMemChunk memChunk =
        processor
            .getWorkMemTable()
            .getWritableMemChunk(
                IDeviceID.Factory.DEFAULT_FACTORY.create(targetDevice),
                AlignedPath.VECTOR_PLACEHOLDER);
    Assert.assertNotNull(memChunk);
    return (AlignedWritableMemChunk) memChunk;
  }

  private void assertAlignedTvListRamCostMatchesActual(String targetDevice) {
    AlignedWritableMemChunk chunk = getAlignedMemChunk(targetDevice);
    AlignedTVList list = chunk.getWorkingTVList();
    long arrayBytes = list.getArrayRamSize();
    long structureBytes = list.getStructureRamSize();
    for (AlignedTVList sorted : chunk.getSortedList()) {
      arrayBytes += sorted.getArrayRamSize();
      structureBytes += sorted.getStructureRamSize();
    }
    IMemTable table = processor.getWorkMemTable();
    Assert.assertEquals(arrayBytes + structureBytes, table.getTVListsRamCost());
    Assert.assertEquals(arrayBytes, table.getArrayMemoryBlock().getUsedMemoryInBytes());
    Assert.assertEquals(structureBytes, table.getStructureMemoryBlock().getUsedMemoryInBytes());
    assertTrue(table.getStructureMemoryBlock().getUsedMemoryInBytes() > 0);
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

  private long binaryColumnSize(String[] values) {
    return binaryColumnSize(values, null);
  }

  private long binaryColumnSize(String[] values, BitMap nullValues) {
    long size = 0;
    for (int index = 0; index < values.length; index++) {
      if (nullValues == null || !nullValues.isMarked(index)) {
        size += MemUtils.getBinarySize(new Binary(values[index].getBytes(StandardCharsets.UTF_8)));
      }
    }
    return size;
  }

  private InsertTabletNode genAlignedBinaryTablet(String[] values) throws IllegalPathException {
    long[] times = new long[values.length];
    Binary[] binaryValues = new Binary[values.length];
    for (int rowIndex = 0; rowIndex < values.length; rowIndex++) {
      times[rowIndex] = rowIndex;
      binaryValues[rowIndex] = new Binary(values[rowIndex].getBytes(StandardCharsets.UTF_8));
    }
    MeasurementSchema schema = new MeasurementSchema("sText", TSDataType.TEXT, TSEncoding.PLAIN);
    return new InsertTabletNode(
        new QueryId("test_write").genPlanNodeId(),
        new PartialPath(deviceId),
        true,
        new String[] {"sText"},
        new TSDataType[] {TSDataType.TEXT},
        new MeasurementSchema[] {schema},
        times,
        null,
        new Object[] {binaryValues},
        values.length);
  }

  private InsertTabletNode genAlignedTablet(String[] measurements, int rowCount, long startTime)
      throws IllegalPathException {
    TSDataType[] dataTypes = new TSDataType[measurements.length];
    MeasurementSchema[] schemas = new MeasurementSchema[measurements.length];
    Object[] columns = new Object[measurements.length];
    for (int i = 0; i < measurements.length; i++) {
      dataTypes[i] = TSDataType.INT32;
      schemas[i] = new MeasurementSchema(measurements[i], TSDataType.INT32, encoding);
      columns[i] = new int[rowCount];
    }
    long[] times = new long[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = startTime + row;
      for (Object column : columns) {
        ((int[]) column)[row] = row;
      }
    }
    return new InsertTabletNode(
        new QueryId("test_write").genPlanNodeId(),
        new PartialPath(deviceId),
        true,
        measurements,
        dataTypes,
        schemas,
        times,
        null,
        columns,
        rowCount);
  }

  private InsertTabletNode genCountingAlignedTablet(
      String[] measurements, int rowCount, long startTime, AtomicInteger splitCalls)
      throws IllegalPathException {
    TSDataType[] dataTypes = new TSDataType[measurements.length];
    MeasurementSchema[] schemas = new MeasurementSchema[measurements.length];
    Object[] columns = new Object[measurements.length];
    for (int i = 0; i < measurements.length; i++) {
      dataTypes[i] = TSDataType.INT32;
      schemas[i] = new MeasurementSchema(measurements[i], TSDataType.INT32, encoding);
      columns[i] = new int[rowCount];
    }
    long[] times = new long[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = startTime + row;
      for (Object column : columns) {
        ((int[]) column)[row] = row;
      }
    }
    return new InsertTabletNode(
        new QueryId("test_write").genPlanNodeId(),
        new PartialPath(deviceId),
        true,
        measurements,
        dataTypes,
        schemas,
        times,
        null,
        columns,
        rowCount) {
      @Override
      public List<Pair<IDeviceID, Integer>> splitByDevice(int start, int end) {
        splitCalls.incrementAndGet();
        return super.splitByDevice(start, end);
      }
    };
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
