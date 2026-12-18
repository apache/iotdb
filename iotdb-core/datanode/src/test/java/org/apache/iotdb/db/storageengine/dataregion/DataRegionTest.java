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

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.ShutdownException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.utils.CommonDateTimeUtils;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.exception.query.QueryProcessException;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeSchemaCache;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeTTLCache;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.ICompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.impl.FastCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerSpaceCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.constant.InnerSequenceCompactionSelector;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.constant.InnerUnsequenceCompactionSelector;
import org.apache.iotdb.db.storageengine.dataregion.compaction.utils.CompactionConfigRestorer;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushListener;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushManager;
import org.apache.iotdb.db.storageengine.dataregion.flush.TsFileFlushPolicy;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.ReadOnlyMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.modification.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.snapshot.SnapshotLoader;
import org.apache.iotdb.db.storageengine.dataregion.snapshot.SnapshotTaker;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALNodeRecoverTask;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALRecoverManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.file.UnsealedTsFileRecoverPerformer;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALRecoverListener;
import org.apache.iotdb.db.storageengine.load.metrics.LoadTsFileCostMetricsSet;
import org.apache.iotdb.db.storageengine.rescon.memory.MemTableManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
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
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileOutput;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;

public class DataRegionTest {
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();
  private static final Logger logger = LoggerFactory.getLogger(DataRegionTest.class);

  private String database = "root.vehicle.d0";
  private String systemDir = TestConstant.OUTPUT_DATA_DIR.concat("info");
  private String deviceId = "root.vehicle.d0";
  private String measurementId = "s0";
  private DataRegion dataRegion;
  private QueryContext context = EnvironmentUtils.TEST_QUERY_CONTEXT;

  private double preWriteMemoryVariationReportProportion =
      config.getWriteMemoryVariationReportProportion();
  private InnerSequenceCompactionSelector seqSelector;
  private InnerUnsequenceCompactionSelector unseqSelector;

  @Before
  public void setUp() throws Exception {
    config.setWriteMemoryVariationReportProportion(0);
    EnvironmentUtils.envSetUp();
    dataRegion = new DummyDataRegion(systemDir, database);
    StorageEngine.getInstance().setDataRegion(new DataRegionId(0), dataRegion);
    CompactionTaskManager.getInstance().start();
    seqSelector = config.getInnerSequenceCompactionSelector();
    unseqSelector = config.getInnerUnsequenceCompactionSelector();
    config.setInnerSequenceCompactionSelector(
        InnerSequenceCompactionSelector.SIZE_TIERED_SINGLE_TARGET);
    config.setInnerUnsequenceCompactionSelector(
        InnerUnsequenceCompactionSelector.SIZE_TIERED_SINGLE_TARGET);
  }

  @After
  public void tearDown() throws Exception {
    if (dataRegion != null) {
      dataRegion.syncDeleteDataFiles();
      StorageEngine.getInstance().deleteDataRegion(new DataRegionId(0));
    }
    DataNodeSchemaCache.getInstance().cleanUp();
    DataNodeTTLCache.getInstance().clearAllTTL();
    EnvironmentUtils.cleanDir(TestConstant.OUTPUT_DATA_DIR);
    CompactionTaskManager.getInstance().stop();
    EnvironmentUtils.cleanEnv();
    config.setWriteMemoryVariationReportProportion(preWriteMemoryVariationReportProportion);
    config.setInnerSequenceCompactionSelector(seqSelector);
    config.setInnerUnsequenceCompactionSelector(unseqSelector);
  }

  public static InsertRowNode buildInsertRowNodeByTSRecord(TSRecord record)
      throws IllegalPathException {
    String[] measurements = new String[record.dataPointList.size()];
    MeasurementSchema[] measurementSchemas = new MeasurementSchema[record.dataPointList.size()];
    TSDataType[] dataTypes = new TSDataType[record.dataPointList.size()];
    Object[] values = new Object[record.dataPointList.size()];
    for (int i = 0; i < record.dataPointList.size(); i++) {
      measurements[i] = record.dataPointList.get(i).getMeasurementId();
      measurementSchemas[i] =
          new MeasurementSchema(
              measurements[i],
              record.dataPointList.get(i).getType(),
              TSEncoding.PLAIN,
              CompressionType.UNCOMPRESSED);
      dataTypes[i] = record.dataPointList.get(i).getType();
      values[i] = record.dataPointList.get(i).getValue();
    }
    QueryId queryId = new QueryId("test_write");
    InsertRowNode insertRowNode =
        new InsertRowNode(
            queryId.genPlanNodeId(),
            new PartialPath(record.deviceId),
            false,
            measurements,
            dataTypes,
            record.time,
            values,
            false);
    insertRowNode.setMeasurementSchemas(measurementSchemas);
    return insertRowNode;
  }

  @Test
  public void testSnapshotAfterDeletingUnflushedData() throws Exception {
    dataRegion.setAllowCompaction(false);
    TSRecord record = new TSRecord(1, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    Assert.assertFalse(resource.isClosed());
    dataRegion.deleteByDevice(
        new PartialPath(deviceId, measurementId), Long.MIN_VALUE, Long.MAX_VALUE, -1);

    File snapshotDir = new File(TestConstant.OUTPUT_DATA_DIR, "snapshot-deleted-unflushed");
    try {
      Assert.assertTrue(
          new SnapshotTaker(dataRegion).takeFullSnapshot(snapshotDir.getAbsolutePath(), true));
      Assert.assertTrue(resource.isDeleted());
      Assert.assertFalse(resource.tsFileExists());
      Assert.assertTrue(resource.tryWriteLock());
      resource.writeUnlock();
      DataRegion loaded =
          new SnapshotLoader(snapshotDir.getAbsolutePath(), database, "0")
              .loadSnapshotForStateMachine();
      Assert.assertNotNull(loaded);
      Assert.assertTrue(loaded.getTsFileManager().getTsFileList(true).isEmpty());
      Assert.assertTrue(loaded.getTsFileManager().getTsFileList(false).isEmpty());
    } finally {
      FileUtils.recursivelyDeleteFolder(snapshotDir.getAbsolutePath());
    }
  }

  @Test
  public void testLoadInstallationRetainsOrDeletesTheCompleteSourceGroup() throws Exception {
    for (boolean deleteOrigin : new boolean[] {false, true}) {
      for (boolean withMods : new boolean[] {false, true}) {
        final File sourceDir =
            new File(TestConstant.OUTPUT_DATA_DIR, "load-source-" + deleteOrigin + "-" + withMods);
        Files.createDirectories(sourceDir.toPath());
        final File source = new File(sourceDir, "1-1-0-0.tsfile");
        final MeasurementSchema schema = new MeasurementSchema(measurementId, TSDataType.INT32);
        try (TsFileWriter writer = new TsFileWriter(source)) {
          writer.registerAlignedTimeseries(new Path(deviceId), Collections.singletonList(schema));
          final Tablet tablet = new Tablet(deviceId, Collections.singletonList(schema), 3);
          for (int row = 0; row < 3; row++) {
            tablet.addTimestamp(row, row + 1L);
            tablet.addValue(measurementId, row, row);
          }
          tablet.rowSize = 3;
          writer.writeAligned(tablet);
        }
        final TsFileResource resource = Mockito.spy(new TsFileResource(source));
        resource.setStatus(TsFileResourceStatus.NORMAL);
        resource.updateStartTime(new PlainDeviceID(deviceId), 1);
        resource.updateEndTime(new PlainDeviceID(deviceId), 3);
        resource.serialize();
        final File sourceMods = new File(source + ModificationFile.FILE_SUFFIX);
        if (withMods) {
          try (ModificationFile mods = resource.getModFile()) {
            mods.write(
                new Deletion(
                    new MeasurementPath(deviceId + "." + measurementId), Long.MAX_VALUE, 2, 2));
          }
        }
        // Exercise rebinding even when the source handle was cached before installation.
        resource.getModFile();
        final byte[] data = Files.readAllBytes(source.toPath());
        final byte[] deletions = withMods ? Files.readAllBytes(sourceMods.toPath()) : null;
        final File sourceResource = new File(source + TsFileResource.RESOURCE_SUFFIX);
        final File savedResource = new File(sourceDir, "saved-resource");
        Files.move(sourceResource.toPath(), savedResource.toPath());
        try {
          final LoadFileException failure =
              Assert.assertThrows(
                  LoadFileException.class,
                  () -> dataRegion.loadNewTsFile(resource, deleteOrigin, false, true));
          Assert.assertTrue(
              failure.getMessage(),
              failure.getMessage().contains(sourceResource.getAbsolutePath()));
          final File rejectedTarget = resource.getTsFile();
          Assert.assertNotEquals(source.getAbsolutePath(), rejectedTarget.getAbsolutePath());
          Assert.assertFalse(rejectedTarget.exists());
          Assert.assertFalse(new File(rejectedTarget + ".load-pending").exists());
          Assert.assertFalse(new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).exists());
          Assert.assertFalse(new File(rejectedTarget + ModificationFile.FILE_SUFFIX).exists());
          Assert.assertArrayEquals(data, Files.readAllBytes(source.toPath()));
          Assert.assertEquals(withMods, sourceMods.exists());
        } finally {
          Files.move(savedResource.toPath(), sourceResource.toPath());
          resource.setFile(source);
        }
        final int modFilesBeforeLoad = FileMetrics.getInstance().getModFileNum();
        final long modSizeBeforeLoad = getModFileSize();
        if (withMods) {
          // A nonempty destination directory rejects atomic publication on Windows and Unix.
          Mockito.doAnswer(
                  invocation -> {
                    invocation.callRealMethod();
                    final File file = invocation.getArgument(0);
                    if (!file.getParentFile()
                        .getCanonicalFile()
                        .equals(sourceDir.getCanonicalFile())) {
                      Files.createDirectories(file.toPath());
                      Files.write(file.toPath().resolve("block-publication"), new byte[] {1});
                    }
                    return null;
                  })
              .when(resource)
              .setFile(Mockito.any(File.class));
          File rejectedTarget = null;
          try {
            Assert.assertThrows(
                LoadFileException.class,
                () -> dataRegion.loadNewTsFile(resource, deleteOrigin, false, true));
            rejectedTarget = resource.getTsFile();
            Assert.assertTrue(rejectedTarget.isDirectory());
            Assert.assertTrue(new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).isFile());
            Assert.assertTrue(new File(rejectedTarget + ModificationFile.FILE_SUFFIX).isFile());
            Assert.assertFalse(new File(rejectedTarget + ".load-pending").exists());
            Assert.assertEquals(modFilesBeforeLoad, FileMetrics.getInstance().getModFileNum());
            Assert.assertEquals(modSizeBeforeLoad, getModFileSize());
            Assert.assertArrayEquals(data, Files.readAllBytes(source.toPath()));
            Assert.assertArrayEquals(deletions, Files.readAllBytes(sourceMods.toPath()));
            Assert.assertTrue(sourceResource.isFile());
          } finally {
            Mockito.doCallRealMethod().when(resource).setFile(Mockito.any(File.class));
            if (rejectedTarget != null) {
              // Rollback preserves sidecars at an occupied target; remove this test's
              // blocker/group.
              Files.delete(rejectedTarget.toPath().resolve("block-publication"));
              Files.delete(rejectedTarget.toPath());
              Files.deleteIfExists(
                  new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).toPath());
              Files.deleteIfExists(
                  new File(rejectedTarget + ModificationFile.FILE_SUFFIX).toPath());
            }
            resource.setFile(source);
          }
        }
        dataRegion.loadNewTsFile(resource, deleteOrigin, false, true);
        final File installed = resource.getTsFile();
        Assert.assertArrayEquals(data, Files.readAllBytes(installed.toPath()));
        Assert.assertTrue(new File(installed + TsFileResource.RESOURCE_SUFFIX).isFile());
        Assert.assertFalse(new File(installed + ".load-pending").exists());
        final File installedMods = new File(installed + ModificationFile.FILE_SUFFIX);
        Assert.assertEquals(
            installedMods.getCanonicalFile(),
            new File(resource.getModFile().getFilePath()).getCanonicalFile());
        Assert.assertEquals(withMods ? 1 : 0, resource.getModFile().getModifications().size());
        Assert.assertEquals(withMods, installedMods.exists());
        Assert.assertEquals(
            modFilesBeforeLoad + (withMods ? 1 : 0), FileMetrics.getInstance().getModFileNum());
        Assert.assertEquals(modSizeBeforeLoad + installedMods.length(), getModFileSize());
        if (withMods) {
          Assert.assertArrayEquals(deletions, Files.readAllBytes(installedMods.toPath()));
        }
        Assert.assertEquals(!deleteOrigin, source.exists());
        Assert.assertEquals(
            !deleteOrigin, new File(source + TsFileResource.RESOURCE_SUFFIX).exists());
        Assert.assertEquals(withMods && !deleteOrigin, sourceMods.exists());
      }
    }
  }

  private static long getModFileSize() throws Exception {
    final Field metricsField = FileMetrics.class.getDeclaredField("MODS_FILE_METRICS");
    metricsField.setAccessible(true);
    final Object metrics = metricsField.get(null);
    final Field sizeField = metrics.getClass().getDeclaredField("modFileSize");
    sizeField.setAccessible(true);
    return ((java.util.concurrent.atomic.AtomicLong) sizeField.get(metrics)).get();
  }

  @Test
  public void testLoadRateLimiterAccountsForSourceFileBeforeTransfer() throws Exception {
    final LoadTsFileCostMetricsSet metrics = LoadTsFileCostMetricsSet.getInstance();
    final Field counterField = LoadTsFileCostMetricsSet.class.getDeclaredField("diskIOCounter");
    counterField.setAccessible(true);
    final Counter originalCounter = (Counter) counterField.get(metrics);
    final double originalThroughput = config.getLoadWriteThroughputBytesPerSecond();
    try {
      config.setLoadWriteThroughputBytesPerSecond(0);
      for (boolean deleteOrigin : new boolean[] {false, true}) {
        final File sourceDir =
            new File(TestConstant.OUTPUT_DATA_DIR, "load-rate-source-" + deleteOrigin);
        Files.createDirectories(sourceDir.toPath());
        final File source = new File(sourceDir, "1-1-0-0.tsfile");
        final MeasurementSchema schema = new MeasurementSchema(measurementId, TSDataType.INT32);
        try (TsFileWriter writer = new TsFileWriter(source)) {
          writer.registerAlignedTimeseries(new Path(deviceId), Collections.singletonList(schema));
          final Tablet tablet = new Tablet(deviceId, Collections.singletonList(schema), 1);
          tablet.addTimestamp(0, 1);
          tablet.addValue(measurementId, 0, 42);
          tablet.rowSize = 1;
          writer.writeAligned(tablet);
        }
        final TsFileResource resource = new TsFileResource(source);
        resource.setStatus(TsFileResourceStatus.NORMAL);
        resource.updateStartTime(new PlainDeviceID(deviceId), 1);
        resource.updateEndTime(new PlainDeviceID(deviceId), 1);
        resource.serialize();
        final byte[] sourceBytes = Files.readAllBytes(source.toPath());
        Assert.assertTrue(sourceBytes.length > 0);
        // acquire records the same byte count in this counter, without a timing-based assertion.
        final Counter counter = Mockito.mock(Counter.class);
        counterField.set(metrics, counter);

        dataRegion.loadNewTsFile(resource, deleteOrigin, false, true);

        Mockito.verify(counter).inc(sourceBytes.length);
        Mockito.verifyNoMoreInteractions(counter);
        Assert.assertNotEquals(source.getAbsolutePath(), resource.getTsFile().getAbsolutePath());
        Assert.assertArrayEquals(sourceBytes, Files.readAllBytes(resource.getTsFile().toPath()));
        Assert.assertEquals(!deleteOrigin, source.exists());
        Assert.assertEquals(
            !deleteOrigin, new File(source + TsFileResource.RESOURCE_SUFFIX).exists());
      }
    } finally {
      counterField.set(metrics, originalCounter);
      config.setLoadWriteThroughputBytesPerSecond(originalThroughput);
    }
  }

  @Test
  public void testRejectedRowFlushesOnlySelectedOtherMemtable() throws Exception {
    assertRejectedInsertionFlushesOnlySelectedOtherMemtable(false);
  }

  @Test
  public void testRejectedTabletFlushesOnlySelectedOtherMemtable() throws Exception {
    assertRejectedInsertionFlushesOnlySelectedOtherMemtable(true);
  }

  private void assertRejectedInsertionFlushesOnlySelectedOtherMemtable(boolean tablet)
      throws Exception {
    final SystemInfo systemInfo = SystemInfo.getInstance();
    final int originalWait = config.getMaxWaitingTimeWhenInsertBlocked();
    final int originalPeriod = config.getCheckPeriodWhenInsertBlocked();
    final boolean originalSeparateData = config.isEnableSeparateData();
    final long partitionInterval = TimePartitionUtils.getTimePartitionInterval();
    try {
      config.setEnableSeparateData(true);
      for (int i = 1; i <= 384; i++) {
        insertMemoryAdmissionTestRow(i, i);
      }
      final TsFileProcessor selected =
          dataRegion.getWorkSequenceTsFileProcessors().stream()
              .max(
                  (left, right) ->
                      Long.compare(left.getWorkMemTableRamCost(), right.getWorkMemTableRamCost()))
              .get();
      // Fill the first primitive arrays so that the rejected write owns a new reservation.
      for (int i = 1; i <= 128; i++) {
        insertMemoryAdmissionTestRow(partitionInterval + i, i);
      }
      final TsFileProcessor current =
          dataRegion.getWorkSequenceTsFileProcessors().stream()
              .filter(processor -> processor != selected)
              .findFirst()
              .get();
      insertMemoryAdmissionTestRow(2 * partitionInterval + 1, 1);
      final TsFileProcessor unselected =
          dataRegion.getWorkSequenceTsFileProcessors().stream()
              .filter(processor -> processor != selected && processor != current)
              .findFirst()
              .get();
      final IMemTable currentMemTable = current.getWorkMemTable();
      final IMemTable unselectedMemTable = unselected.getWorkMemTable();
      final IMemTable selectedMemTable = selected.getWorkMemTable();

      final Field regionInfoField = DataRegion.class.getDeclaredField("dataRegionInfo");
      regionInfoField.setAccessible(true);
      final DataRegionInfo regionInfo = (DataRegionInfo) regionInfoField.get(dataRegion);
      final long memoryBefore = regionInfo.getMemCost();
      setMemoryAdmissionTestThreshold("memorySizeForMemtable", 2 * memoryBefore);
      // One new row pushes memory above this threshold. Flushing the largest (selected) memtable
      // brings it back below the threshold, so the current processor remains unselected.
      setMemoryAdmissionTestThreshold("FLUSH_THRESHOLD", (double) memoryBefore);
      setMemoryAdmissionTestThreshold("REJECT_THRESHOLD", (double) memoryBefore - 1);
      config.setMaxWaitingTimeWhenInsertBlocked(5_000);
      config.setCheckPeriodWhenInsertBlocked(10);
      regionInfo.setNeedToReportToSystem(true);

      // Keep the region lock held until the write succeeds. The asynchronous flush submitter
      // cannot acquire it, so the insertion must submit the selected processor itself.
      dataRegion.writeLock("testMemoryAdmission");
      try {
        if (tablet) {
          dataRegion.insertTablet(
              new InsertTabletNode(
                  new PlanNodeId("memoryAdmission"),
                  new PartialPath(deviceId),
                  false,
                  new String[] {measurementId},
                  new TSDataType[] {TSDataType.INT32},
                  new MeasurementSchema[] {new MeasurementSchema(measurementId, TSDataType.INT32)},
                  new long[] {partitionInterval + 129},
                  null,
                  new Object[] {new int[] {129}},
                  1));
        } else {
          insertMemoryAdmissionTestRow(partitionInterval + 129, 129);
        }
        Assert.assertTrue(selectedMemTable.shouldFlush());
        Assert.assertNull(selected.getWorkMemTable());
        Assert.assertSame(currentMemTable, current.getWorkMemTable());
        Assert.assertSame(unselectedMemTable, unselected.getWorkMemTable());
        Assert.assertFalse(currentMemTable.shouldFlush());
        Assert.assertFalse(unselectedMemTable.shouldFlush());
        Assert.assertEquals(129, currentMemTable.getTotalPointsNum());
        Assert.assertFalse(systemInfo.isRejected());
      } finally {
        dataRegion.writeUnlock();
      }

      // A later write still reuses the small current MemTable instead of creating another file.
      insertMemoryAdmissionTestRow(partitionInterval + 130, 130);
      Assert.assertSame(currentMemTable, current.getWorkMemTable());
      Assert.assertEquals(3, dataRegion.getTsFileManager().getTsFileList(true).size());
      dataRegion.syncCloseAllWorkingTsFileProcessors();
      int points = 0;
      for (TsFileResource resource : dataRegion.getTsFileManager().getTsFileList(true)) {
        try (TsFileSequenceReader reader = new TsFileSequenceReader(resource.getTsFilePath());
            TsFileReader tsFileReader = new TsFileReader(reader)) {
          final QueryDataSet dataSet =
              tsFileReader.query(
                  QueryExpression.create(
                      Collections.singletonList(new Path(deviceId, measurementId, false)), null));
          while (dataSet.hasNext()) {
            final RowRecord row = dataSet.next();
            Assert.assertEquals(
                row.getTimestamp() % partitionInterval, row.getFields().get(0).getIntV());
            points++;
          }
        }
      }
      Assert.assertEquals(515, points);
    } finally {
      systemInfo.allocateWriteMemory();
      config.setMaxWaitingTimeWhenInsertBlocked(originalWait);
      config.setCheckPeriodWhenInsertBlocked(originalPeriod);
      config.setEnableSeparateData(originalSeparateData);
    }
  }

  private void insertMemoryAdmissionTestRow(long time, int value) throws Exception {
    final TSRecord record = new TSRecord(time, deviceId);
    record.addTuple(
        DataPoint.getDataPoint(TSDataType.INT32, measurementId, Integer.toString(value)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
  }

  private void setMemoryAdmissionTestThreshold(String name, Object value) throws Exception {
    final Field field = SystemInfo.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(SystemInfo.getInstance(), value);
  }

  // A force failure must retain the unsealed file path so restart can replay its active WAL.
  @Test
  public void testTsFileForceFailurePreservesFileForWalRecovery() throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      TSRecord record = new TSRecord(1, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "1"));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      TsFileProcessor processor = dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
      TsFileResource resource = processor.getTsFileResource();
      File tsFile = resource.getTsFile();

      Field processorWriterField = TsFileProcessor.class.getDeclaredField("writer");
      processorWriterField.setAccessible(true);
      RestorableTsFileIOWriter processorWriter =
          (RestorableTsFileIOWriter) processorWriterField.get(processor);
      TsFileOutput failingOutput = Mockito.spy(processorWriter.getTsFileOutput());
      Mockito.doThrow(new IOException("injected TsFile force failure")).when(failingOutput).force();
      Field outputField = TsFileIOWriter.class.getDeclaredField("out");
      outputField.setAccessible(true);
      outputField.set(processorWriter, failingOutput);

      dataRegion.asyncCloseOneTsFileProcessor(true, processor).get(30, TimeUnit.SECONDS);

      Assert.assertTrue(processor.shouldKeepTsFileForWalRecovery());
      Assert.assertTrue(tsFile.exists());
      Assert.assertFalse(resource.resourceFileExists());
      Assert.assertFalse(new File(tsFile.getAbsolutePath() + ".broken").exists());
      Assert.assertTrue(dataRegion.getTsFileManager().getTsFileList(true).isEmpty());

      Field walNodeField = TsFileProcessor.class.getDeclaredField("walNode");
      walNodeField.setAccessible(true);
      WALNode walNode = (WALNode) walNodeField.get(processor);
      walNode.rollWALFile();

      UnsealedTsFileRecoverPerformer recoverPerformer =
          new UnsealedTsFileRecoverPerformer(new TsFileResource(tsFile), true, ignored -> {});
      WALRecoverManager.getInstance().clear();
      WALRecoverListener recoverListener =
          WALRecoverManager.getInstance().addRecoverPerformer(recoverPerformer);
      Assert.assertNotNull(recoverListener);
      CountDownLatch recoveryLatch = new CountDownLatch(1);
      new WALNodeRecoverTask(walNode.getLogDirectory(), recoveryLatch).run();
      Assert.assertEquals(0, recoveryLatch.getCount());
      Assert.assertEquals(WALRecoverListener.Status.SUCCESS, recoverListener.waitForResult());

      try (TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath());
          TsFileReader readTsFile = new TsFileReader(reader)) {
        QueryDataSet queryDataSet =
            readTsFile.query(
                QueryExpression.create(
                    Collections.singletonList(new Path(deviceId, measurementId, false)), null));
        Assert.assertTrue(queryDataSet.hasNext());
        RowRecord rowRecord = queryDataSet.next();
        Assert.assertEquals(1, rowRecord.getTimestamp());
        Assert.assertEquals(1, rowRecord.getFields().get(0).getIntV());
        Assert.assertFalse(queryDataSet.hasNext());
      }
    } finally {
      config.setWalMode(originalWalMode);
    }
  }

  @Test
  public void testUnseqUnsealedDelete()
      throws WriteProcessException, IOException, MetadataException {
    TSRecord record = new TSRecord(10000, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 1; j <= 10; j++) {
      record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseWorkingTsFileProcessors(false);

    for (int j = 11; j <= 20; j++) {
      record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    PartialPath fullPath =
        new MeasurementPath(
            deviceId,
            measurementId,
            new MeasurementSchema(
                measurementId,
                TSDataType.INT32,
                TSEncoding.RLE,
                CompressionType.UNCOMPRESSED,
                Collections.emptyMap()));

    dataRegion.deleteByDevice(new PartialPath(deviceId, measurementId), 0, 15L, -1);

    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    for (TsFileProcessor tsfileProcessor : dataRegion.getWorkUnsequenceTsFileProcessors()) {
      tsfileProcessor.query(
          Collections.singletonList(fullPath),
          EnvironmentUtils.TEST_QUERY_CONTEXT,
          tsfileResourcesForQuery,
          null);
    }

    Assert.assertEquals(1, tsfileResourcesForQuery.size());
    List<ReadOnlyMemChunk> memChunks = tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(fullPath);
    long time = 16;
    for (ReadOnlyMemChunk memChunk : memChunks) {
      IPointReader iterator = memChunk.getPointReader();
      while (iterator.hasNextTimeValuePair()) {
        TimeValuePair timeValuePair = iterator.nextTimeValuePair();
        Assert.assertEquals(time++, timeValuePair.getTimestamp());
      }
    }
  }

  @Test
  public void testSequenceSyncClose()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    for (int j = 1; j <= 10; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testIoTDBTabletWriteAndSyncClose()
      throws QueryProcessException, IllegalPathException, WriteProcessException {
    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[100];
    Object[] columns = new Object[2];
    columns[0] = new int[100];
    columns[1] = new long[100];

    for (int r = 0; r < 100; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = r;
      ((long[]) columns[1])[r] = r;
    }

    BitMap[] bitMaps = new BitMap[2];
    bitMaps[0] = new BitMap(100);
    bitMaps[1] = new BitMap(100);
    for (int r = 0; r < 100; r++) {
      if (r % 2 == 0) {
        bitMaps[0].mark(r);
      } else {
        bitMaps[1].mark(r);
      }
    }

    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            bitMaps,
            columns,
            times.length);
    int hashCode1 = Arrays.hashCode((int[]) columns[0]);
    int hashCode2 = Arrays.hashCode((long[]) columns[1]);
    dataRegion.insertTablet(insertTabletNode1);
    // the hashCode should not be changed when insert
    Assert.assertEquals(hashCode1, Arrays.hashCode((int[]) columns[0]));
    Assert.assertEquals(hashCode2, Arrays.hashCode((long[]) columns[1]));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 50; r < 149; r++) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }

    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements.clone(),
            dataTypes.clone(),
            measurementSchemas.clone(),
            times,
            null,
            columns.clone(),
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(2, queryDataSource.getSeqResources().size());
    Assert.assertEquals(1, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testIoTDBTabletWriteAndDeleteDataRegion()
      throws QueryProcessException,
          IllegalPathException,
          WriteProcessException,
          TsFileProcessorException {
    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[100];
    Object[] columns = new Object[2];
    columns[0] = new int[100];
    columns[1] = new long[100];

    for (int r = 0; r < 100; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = 1;
      ((long[]) columns[1])[r] = 1;
    }

    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode1);

    for (int r = 50; r < 149; r++) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }

    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    Assert.assertTrue(SystemInfo.getInstance().getTotalMemTableSize() > 0);
    dataRegion.syncDeleteDataFiles();
    Assert.assertEquals(0, SystemInfo.getInstance().getTotalMemTableSize());

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
  }

  @Test
  public void testEmptyTabletWriteAndSyncClose()
      throws QueryProcessException, IllegalPathException, WriteProcessException {
    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[100];
    Object[] columns = new Object[2];
    columns[0] = new int[100];
    columns[1] = new long[100];
    BitMap[] bitMaps = new BitMap[2];
    bitMaps[0] = new BitMap(100);
    bitMaps[1] = new BitMap(100);

    for (int r = 0; r < 100; r++) {
      times[r] = r;
      bitMaps[0].mark(r);
      bitMaps[1].mark(r);
    }

    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            bitMaps,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 50; r < 149; r++) {
      times[r - 50] = r;
      bitMaps[0].mark(r - 50);
      bitMaps[1].mark(r - 50);
    }

    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            bitMaps,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testAllMeasurementsFailedTabletWriteAndSyncClose()
      throws QueryProcessException, IllegalPathException, WriteProcessException {
    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[100];
    Object[] columns = new Object[2];
    columns[0] = new int[100];
    columns[1] = new long[100];

    for (int r = 0; r < 100; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = 1;
      ((long[]) columns[1])[r] = 1;
    }

    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements.clone(),
            dataTypes.clone(),
            measurementSchemas.clone(),
            times,
            null,
            columns.clone(),
            times.length);
    insertTabletNode1.markFailedMeasurement(0);
    insertTabletNode1.markFailedMeasurement(1);
    insertTabletNode1.setFailedMeasurementNumber(2);

    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 50; r < 149; r++) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }

    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements.clone(),
            dataTypes.clone(),
            measurementSchemas.clone(),
            times,
            null,
            columns.clone(),
            times.length);
    insertTabletNode2.markFailedMeasurement(0);
    insertTabletNode2.markFailedMeasurement(1);
    insertTabletNode2.setFailedMeasurementNumber(2);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testSeqAndUnSeqSyncClose()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    Assert.assertEquals(10, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testAllMeasurementsFailedRecordSeqAndUnSeqSyncClose()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.markFailedMeasurement(0);
      rowNode.setFailedMeasurementNumber(1);
      dataRegion.insert(rowNode);
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.markFailedMeasurement(0);
      rowNode.setFailedMeasurementNumber(1);
      dataRegion.insert(rowNode);
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);
    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testDisableSeparateDataForInsertRowPlan()
      throws WriteProcessException, QueryProcessException, IllegalPathException, IOException {
    boolean defaultValue = config.isEnableSeparateData();
    config.setEnableSeparateData(false);

    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);
    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(20, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      Assert.assertTrue(resource.isClosed());
    }

    config.setEnableSeparateData(defaultValue);
  }

  @Test
  public void testDisableSeparateDataForInsertTablet1()
      throws QueryProcessException, IllegalPathException, IOException, WriteProcessException {
    boolean defaultEnableDiscard = config.isEnableSeparateData();
    long defaultTimePartition = COMMON_CONFIG.getTimePartitionInterval();
    config.setEnableSeparateData(false);
    COMMON_CONFIG.setTimePartitionInterval(100000);

    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[100];
    Object[] columns = new Object[2];
    columns[0] = new int[100];
    columns[1] = new long[100];

    for (int r = 0; r < 100; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = 1;
      ((long[]) columns[1])[r] = 1;
    }
    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 149; r >= 50; r--) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }
    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }

    config.setEnableSeparateData(defaultEnableDiscard);
    COMMON_CONFIG.setTimePartitionInterval(defaultTimePartition);
  }

  @Test
  public void testDisableSeparateDataForInsertTablet2()
      throws QueryProcessException, IllegalPathException, IOException, WriteProcessException {
    boolean defaultEnableDiscard = config.isEnableSeparateData();
    long defaultTimePartition = COMMON_CONFIG.getTimePartitionInterval();
    config.setEnableSeparateData(false);
    COMMON_CONFIG.setTimePartitionInterval(1200000);

    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[1200];
    Object[] columns = new Object[2];
    columns[0] = new int[1200];
    columns[1] = new long[1200];

    for (int r = 0; r < 1200; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = 1;
      ((long[]) columns[1])[r] = 1;
    }
    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 1249; r >= 50; r--) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }
    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }

    config.setEnableSeparateData(defaultEnableDiscard);
    COMMON_CONFIG.setTimePartitionInterval(defaultTimePartition);
  }

  @Test
  public void testDisableSeparateDataForInsertTablet3()
      throws QueryProcessException, IllegalPathException, IOException, WriteProcessException {
    boolean defaultEnableDiscard = config.isEnableSeparateData();
    long defaultTimePartition = COMMON_CONFIG.getTimePartitionInterval();
    config.setEnableSeparateData(false);
    COMMON_CONFIG.setTimePartitionInterval(1000000);

    String[] measurements = new String[2];
    measurements[0] = "s0";
    measurements[1] = "s1";
    TSDataType[] dataTypes = new TSDataType[2];
    dataTypes[0] = TSDataType.INT32;
    dataTypes[1] = TSDataType.INT64;

    MeasurementSchema[] measurementSchemas = new MeasurementSchema[2];
    measurementSchemas[0] = new MeasurementSchema("s0", TSDataType.INT32, TSEncoding.PLAIN);
    measurementSchemas[1] = new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN);

    long[] times = new long[1200];
    Object[] columns = new Object[2];
    columns[0] = new int[1200];
    columns[1] = new long[1200];

    for (int r = 0; r < 1200; r++) {
      times[r] = r;
      ((int[]) columns[0])[r] = 1;
      ((long[]) columns[1])[r] = 1;
    }
    InsertTabletNode insertTabletNode1 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int r = 1249; r >= 50; r--) {
      times[r - 50] = r;
      ((int[]) columns[0])[r - 50] = 1;
      ((long[]) columns[1])[r - 50] = 1;
    }
    InsertTabletNode insertTabletNode2 =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.vehicle.d0"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }

    config.setEnableSeparateData(defaultEnableDiscard);
    COMMON_CONFIG.setTimePartitionInterval(defaultTimePartition);
  }

  @Test
  public void testInsertUnSequenceRows()
      throws IllegalPathException,
          WriteProcessRejectException,
          QueryProcessException,
          DataRegionException,
          TsFileProcessorException {
    DataRegion dataRegion1 = new DummyDataRegion(systemDir, "root.Rows");
    long[] time = new long[] {3, 4, 1, 2};
    List<Integer> indexList = new ArrayList<>();
    List<InsertRowNode> nodes = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      TSRecord record = new TSRecord(time[i], "root.Rows");
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(i)));
      nodes.add(buildInsertRowNodeByTSRecord(record));
      indexList.add(i);
    }
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);
    dataRegion1.insert(insertRowsNode);
    dataRegion1.syncCloseAllWorkingTsFileProcessors();
    QueryDataSource queryDataSource =
        dataRegion1.query(
            Collections.singletonList(new PartialPath("root.Rows", measurementId)),
            "root.Rows",
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    dataRegion1.syncDeleteDataFiles();
  }

  @Test
  public void testInsertRowPropagatesTsFileProcessorCreationFailure()
      throws IllegalPathException, DataRegionException, TsFileProcessorException {
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.fail_row");
    dataRegion1.setTsFileProcessorSupplier(
        (timePartitionId, sequence) -> {
          throw new WriteProcessRejectException("mock creation failure");
        });

    final TSRecord record = new TSRecord(1, "root.fail_row");
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1)));
    final InsertRowNode insertRowNode = buildInsertRowNodeByTSRecord(record);

    try {
      dataRegion1.insert(insertRowNode);
      Assert.fail("Expected WriteProcessRejectException");
    } catch (WriteProcessRejectException e) {
      Assert.assertTrue(e.getMessage().contains("mock creation failure"));
    } catch (WriteProcessException e) {
      Assert.fail("Expected WriteProcessRejectException but got " + e.getClass().getSimpleName());
    } finally {
      dataRegion1.syncDeleteDataFiles();
    }
  }

  @Test
  public void testInsertRowsMarkAllFailedRowsForSameProcessor() throws Exception {
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.fail_rows");
    final TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Mockito.doThrow(new WriteProcessException("mock insert rows failure"))
        .when(processor)
        .insert(any(InsertRowsNode.class), any(long[].class));
    Mockito.when(processor.shouldFlush()).thenReturn(false);
    Mockito.when(processor.isSequence()).thenReturn(true);
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);

    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> nodes = new ArrayList<>();
    for (long time : new long[] {1, 2}) {
      final TSRecord record = new TSRecord(time, "root.fail_rows");
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(time)));
      nodes.add(buildInsertRowNodeByTSRecord(record));
    }
    final InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);

    try {
      dataRegion1.insert(insertRowsNode);
      Assert.fail("Expected BatchProcessException");
    } catch (BatchProcessException e) {
      Assert.assertEquals(2, insertRowsNode.getResults().size());
      Assert.assertEquals(
          TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(),
          insertRowsNode.getResults().get(0).getCode());
      Assert.assertEquals(
          TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(),
          insertRowsNode.getResults().get(1).getCode());
    } finally {
      dataRegion1.syncDeleteDataFiles();
    }
  }

  @Test
  public void testInsertRowsSkipsRowsRejectedByTTL() throws Exception {
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.ttl_rows");
    final TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Mockito.when(processor.shouldFlush()).thenReturn(false);
    Mockito.when(processor.isSequence()).thenReturn(true);
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);
    DataNodeTTLCache.getInstance().setTTL("root.ttl_rows", 60_000);

    final long expiredTime = 1L;
    final long liveTime = CommonDateTimeUtils.currentTime();
    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> nodes = new ArrayList<>();
    for (long time : new long[] {expiredTime, liveTime}) {
      final TSRecord record = new TSRecord(time, "root.ttl_rows");
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "1"));
      nodes.add(buildInsertRowNodeByTSRecord(record));
    }
    final InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);

    try {
      dataRegion1.insert(insertRowsNode);
      Assert.fail("Expected BatchProcessException");
    } catch (BatchProcessException e) {
      Assert.assertEquals(1, insertRowsNode.getResults().size());
      Assert.assertEquals(
          TSStatusCode.OUT_OF_TTL.getStatusCode(), insertRowsNode.getResults().get(0).getCode());
      Assert.assertTrue(nodes.get(0).allMeasurementFailed());

      final ArgumentCaptor<InsertRowsNode> capturedNode =
          ArgumentCaptor.forClass(InsertRowsNode.class);
      Mockito.verify(processor).insert(capturedNode.capture(), any(long[].class));
      Assert.assertEquals(1, capturedNode.getValue().getInsertRowNodeList().size());
      Assert.assertEquals(
          liveTime, capturedNode.getValue().getInsertRowNodeList().get(0).getTime());
      Assert.assertEquals(1, capturedNode.getValue().getInsertRowNodeIndexList().get(0).intValue());
    } finally {
      dataRegion1.syncDeleteDataFiles();
      DataNodeTTLCache.getInstance().clearAllTTL();
    }
  }

  @Test
  public void testInsertRowsLastCacheSkipsFailedRows() throws Exception {
    final boolean originalLastCacheEnable = COMMON_CONFIG.isLastCacheEnable();
    COMMON_CONFIG.setLastCacheEnable(true);

    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.cache_rows");
    final TsFileProcessor successProcessor = Mockito.mock(TsFileProcessor.class);
    Mockito.when(successProcessor.shouldFlush()).thenReturn(false);
    Mockito.when(successProcessor.isSequence()).thenReturn(true);
    final long failingTime = TimePartitionUtils.getTimePartitionInterval() + 1;
    final long failingPartitionId = TimePartitionUtils.getTimePartitionId(failingTime);
    dataRegion1.setTsFileProcessorSupplier(
        (timePartitionId, sequence) -> {
          if (timePartitionId == failingPartitionId) {
            throw new WriteProcessException("mock row failure");
          }
          return successProcessor;
        });

    final MeasurementPath lastCachePath =
        new MeasurementPath(
            "root.cache_rows",
            measurementId,
            new MeasurementSchema(
                measurementId, TSDataType.INT32, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
    DataNodeSchemaCache.getInstance()
        .declareLastCache(dataRegion1.getDatabaseName(), lastCachePath);

    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> nodes = new ArrayList<>();
    final long[] times = new long[] {1, failingTime};
    final int[] values = new int[] {10, 20};
    for (int i = 0; i < times.length; i++) {
      final long time = times[i];
      final TSRecord record = new TSRecord(time, "root.cache_rows");
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(values[i])));
      nodes.add(buildInsertRowNodeByTSRecord(record));
    }
    final InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);

    try {
      dataRegion1.insert(insertRowsNode);
      Assert.fail("Expected BatchProcessException");
    } catch (BatchProcessException e) {
      final TimeValuePair lastCache = DataNodeSchemaCache.getInstance().getLastCache(lastCachePath);
      Assert.assertNotNull(lastCache);
      Assert.assertEquals(1, lastCache.getTimestamp());
      Assert.assertEquals(10, lastCache.getValue().getInt());
    } finally {
      dataRegion1.syncDeleteDataFiles();
      COMMON_CONFIG.setLastCacheEnable(originalLastCacheEnable);
    }
  }

  @Test
  public void testInsertTabletLastCacheSkipsFailedRows() throws Exception {
    final boolean originalLastCacheEnable = COMMON_CONFIG.isLastCacheEnable();
    COMMON_CONFIG.setLastCacheEnable(true);

    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.cache_tablet");
    final TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Mockito.doAnswer(
            invocation -> {
              TSStatus[] results = invocation.getArgument(3);
              results[0] = RpcUtils.SUCCESS_STATUS;
              results[1] =
                  RpcUtils.getStatus(
                      TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode(), "mock row failure");
              throw new WriteProcessException("mock tablet failure");
            })
        .when(processor)
        .insertTablet(any(InsertTabletNode.class), anyInt(), anyInt(), any(TSStatus[].class));
    Mockito.when(processor.shouldFlush()).thenReturn(false);
    Mockito.when(processor.isSequence()).thenReturn(true);
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);

    final MeasurementPath lastCachePath =
        new MeasurementPath(
            "root.cache_tablet",
            measurementId,
            new MeasurementSchema(
                measurementId, TSDataType.INT32, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
    DataNodeSchemaCache.getInstance()
        .declareLastCache(dataRegion1.getDatabaseName(), lastCachePath);

    final String[] measurements = new String[] {measurementId};
    final TSDataType[] dataTypes = new TSDataType[] {TSDataType.INT32};
    final MeasurementSchema[] measurementSchemas =
        new MeasurementSchema[] {
          new MeasurementSchema(measurementId, TSDataType.INT32, TSEncoding.PLAIN)
        };
    final long[] times = new long[] {1, 2};
    final Object[] columns = new Object[] {new int[] {10, 20}};
    final InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.cache_tablet"),
            false,
            measurements,
            dataTypes,
            measurementSchemas,
            times,
            null,
            columns,
            times.length);

    try {
      dataRegion1.insertTablet(insertTabletNode);
      Assert.fail("Expected BatchProcessException");
    } catch (BatchProcessException e) {
      final TimeValuePair lastCache = DataNodeSchemaCache.getInstance().getLastCache(lastCachePath);
      Assert.assertNotNull(lastCache);
      Assert.assertEquals(1, lastCache.getTimestamp());
      Assert.assertEquals(10, lastCache.getValue().getInt());
    } finally {
      dataRegion1.syncDeleteDataFiles();
      COMMON_CONFIG.setLastCacheEnable(originalLastCacheEnable);
    }
  }

  @Test
  public void testSmallReportProportionInsertRow()
      throws WriteProcessException,
          QueryProcessException,
          IllegalPathException,
          IOException,
          DataRegionException,
          TsFileProcessorException {
    double defaultValue = config.getWriteMemoryVariationReportProportion();
    config.setWriteMemoryVariationReportProportion(0);
    DataRegion dataRegion1 = new DummyDataRegion(systemDir, "root.ln22");

    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(j, "root.ln22");
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion1.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion1.syncCloseAllWorkingTsFileProcessors();
    }
    dataRegion1.syncCloseAllWorkingTsFileProcessors();
    QueryDataSource queryDataSource =
        dataRegion1.query(
            Collections.singletonList(new PartialPath("root.ln22", measurementId)),
            "root.ln22",
            context,
            null,
            null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      Assert.assertTrue(resource.isClosed());
    }

    dataRegion1.syncDeleteDataFiles();
    config.setWriteMemoryVariationReportProportion(defaultValue);
  }

  @Test
  public void testMerge()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    int originCandidateFileNum =
        IoTDBDescriptor.getInstance().getConfig().getInnerCompactionCandidateFileNum();
    IoTDBDescriptor.getInstance().getConfig().setInnerCompactionCandidateFileNum(9);
    boolean originEnableSeqSpaceCompaction =
        IoTDBDescriptor.getInstance().getConfig().isEnableSeqSpaceCompaction();
    boolean originEnableUnseqSpaceCompaction =
        IoTDBDescriptor.getInstance().getConfig().isEnableUnseqSpaceCompaction();
    boolean originEnableCrossSpaceCompaction =
        IoTDBDescriptor.getInstance().getConfig().isEnableCrossSpaceCompaction();
    IoTDBDescriptor.getInstance().getConfig().setEnableSeqSpaceCompaction(true);
    IoTDBDescriptor.getInstance().getConfig().setEnableUnseqSpaceCompaction(true);
    IoTDBDescriptor.getInstance().getConfig().setEnableCrossSpaceCompaction(false);
    long finishedCompactionTaskNumWhenTestStart =
        CompactionTaskManager.getInstance().getFinishedTaskNum();
    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    dataRegion.compact();
    long totalWaitingTime = 0;
    do {
      // wait
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        e.printStackTrace();
      }
      totalWaitingTime += 100;
      if (totalWaitingTime % 1000 == 0) {
        logger.warn("has waited for {} seconds", totalWaitingTime / 1000);
      }
      if (totalWaitingTime > 120_000) {
        Assert.fail();
        break;
      }
    } while (CompactionTaskManager.getInstance().getFinishedTaskNum()
        <= finishedCompactionTaskNumWhenTestStart + 1);

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(new PartialPath(deviceId, measurementId)),
            deviceId,
            context,
            null,
            null);
    Assert.assertEquals(2, queryDataSource.getSeqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      Assert.assertTrue(resource.isClosed());
    }
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setInnerCompactionCandidateFileNum(originCandidateFileNum);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setEnableSeqSpaceCompaction(originEnableSeqSpaceCompaction);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setEnableCrossSpaceCompaction(originEnableCrossSpaceCompaction);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setEnableUnseqSpaceCompaction(originEnableUnseqSpaceCompaction);
  }

  @Ignore
  @Test
  public void testDeleteDatabaseWhenCompacting() throws Exception {
    IoTDBDescriptor.getInstance().getConfig().setInnerCompactionCandidateFileNum(10);
    try {
      for (int j = 0; j < 10; j++) {
        TSRecord record = new TSRecord(j, deviceId);
        record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
        dataRegion.insert(buildInsertRowNodeByTSRecord(record));
        dataRegion.syncCloseAllWorkingTsFileProcessors();
      }
      dataRegion.syncCloseAllWorkingTsFileProcessors();
      ICompactionPerformer performer = new FastCompactionPerformer(false);
      performer.setSourceFiles(dataRegion.getSequenceFileList());
      InnerSpaceCompactionTask task =
          new InnerSpaceCompactionTask(
              0,
              dataRegion.getTsFileManager(),
              dataRegion.getSequenceFileList(),
              true,
              performer,
              0);
      CompactionTaskManager.getInstance().addTaskToWaitingQueue(task);
      Thread.sleep(20);
      List<DataRegion> dataRegions = StorageEngine.getInstance().getAllDataRegions();
      List<DataRegion> regionsToBeDeleted = new ArrayList<>();
      for (DataRegion region : dataRegions) {
        if (region.getDatabaseName().equals(database)) {
          regionsToBeDeleted.add(region);
        }
      }
      for (DataRegion region : regionsToBeDeleted) {
        StorageEngine.getInstance()
            .deleteDataRegion(new DataRegionId(Integer.parseInt(region.getDataRegionIdString())));
      }
      Thread.sleep(500);

      for (TsFileResource resource : dataRegion.getSequenceFileList()) {
        Assert.assertFalse(resource.getTsFile().exists());
      }
      TsFileResource targetTsFileResource =
          TsFileNameGenerator.getInnerCompactionTargetFileResource(
              dataRegion.getSequenceFileList(), true);
      Assert.assertFalse(targetTsFileResource.getTsFile().exists());
      String dataDirectory = targetTsFileResource.getTsFile().getParent();
      File logFile =
          new File(
              dataDirectory
                  + File.separator
                  + targetTsFileResource.getTsFile().getName()
                  + CompactionLogger.INNER_COMPACTION_LOG_NAME_SUFFIX);
      Assert.assertFalse(logFile.exists());
      Assert.assertFalse(CommonDescriptor.getInstance().getConfig().isReadOnly());
      Assert.assertTrue(dataRegion.getTsFileManager().isAllowCompaction());
    } finally {
      new CompactionConfigRestorer().restoreCompactionConfig();
    }
  }

  @Test
  public void testTimedFlushSeqMemTable()
      throws IllegalPathException, InterruptedException, WriteProcessException, ShutdownException {
    // create one sequence memtable
    TSRecord record = new TSRecord(10000, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    Assert.assertEquals(1, MemTableManager.getInstance().getCurrentMemtableNumber());

    // change config & reboot timed service
    boolean prevEnableTimedFlushSeqMemtable = config.isEnableTimedFlushSeqMemtable();
    long preFLushInterval = config.getSeqMemtableFlushInterval();
    config.setEnableTimedFlushSeqMemtable(true);
    config.setSeqMemtableFlushInterval(5);
    StorageEngine.getInstance().rebootTimedService();

    Thread.sleep(500);

    Assert.assertEquals(1, dataRegion.getWorkSequenceTsFileProcessors().size());
    TsFileProcessor tsFileProcessor =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
    FlushManager flushManager = FlushManager.getInstance();

    // flush the sequence memtable
    tsFileProcessor.getWorkMemTable().getUpdateTime();
    Thread.sleep(500);
    dataRegion.timedFlushSeqMemTable();

    // wait until memtable flush task is done
    int waitCnt = 0;
    while (tsFileProcessor.getFlushingMemTableSize() != 0
        || tsFileProcessor.isManagedByFlushManager()
        || flushManager.getNumberOfPendingTasks() != 0
        || flushManager.getNumberOfPendingSubTasks() != 0
        || flushManager.getNumberOfWorkingTasks() != 0
        || flushManager.getNumberOfWorkingSubTasks() != 0) {
      Thread.sleep(500);
      ++waitCnt;
      if (waitCnt % 10 == 0) {
        logger.info("already wait {} s", waitCnt / 2);
      }
    }

    Assert.assertEquals(0, MemTableManager.getInstance().getCurrentMemtableNumber());

    config.setEnableTimedFlushSeqMemtable(prevEnableTimedFlushSeqMemtable);
    config.setSeqMemtableFlushInterval(preFLushInterval);
  }

  @Test
  public void testTimedFlushUnseqMemTable()
      throws IllegalPathException, InterruptedException, WriteProcessException, ShutdownException {
    // create one sequence memtable & close
    TSRecord record = new TSRecord(10000, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    Assert.assertEquals(1, MemTableManager.getInstance().getCurrentMemtableNumber());
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertEquals(0, MemTableManager.getInstance().getCurrentMemtableNumber());

    // create one unsequence memtable
    record = new TSRecord(1, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    Assert.assertEquals(1, MemTableManager.getInstance().getCurrentMemtableNumber());

    // change config & reboot timed service
    boolean prevEnableTimedFlushUnseqMemtable = config.isEnableTimedFlushUnseqMemtable();
    long preFLushInterval = config.getUnseqMemtableFlushInterval();
    config.setEnableTimedFlushUnseqMemtable(true);
    config.setUnseqMemtableFlushInterval(5);
    StorageEngine.getInstance().rebootTimedService();

    Thread.sleep(500);

    Assert.assertEquals(1, dataRegion.getWorkUnsequenceTsFileProcessors().size());
    TsFileProcessor tsFileProcessor =
        dataRegion.getWorkUnsequenceTsFileProcessors().iterator().next();
    FlushManager flushManager = FlushManager.getInstance();

    // flush the unsequence memtable
    tsFileProcessor.getWorkMemTable().getUpdateTime();
    Thread.sleep(500);
    dataRegion.timedFlushUnseqMemTable();

    // wait until memtable flush task is done
    int waitCnt = 0;
    while (tsFileProcessor.getFlushingMemTableSize() != 0
        || tsFileProcessor.isManagedByFlushManager()
        || flushManager.getNumberOfPendingTasks() != 0
        || flushManager.getNumberOfPendingSubTasks() != 0
        || flushManager.getNumberOfWorkingTasks() != 0
        || flushManager.getNumberOfWorkingSubTasks() != 0) {
      Thread.sleep(500);
      ++waitCnt;
      if (waitCnt % 10 == 0) {
        logger.info("already wait {} s", waitCnt / 2);
      }
    }

    Assert.assertEquals(0, MemTableManager.getInstance().getCurrentMemtableNumber());

    config.setEnableTimedFlushUnseqMemtable(prevEnableTimedFlushUnseqMemtable);
    config.setUnseqMemtableFlushInterval(preFLushInterval);
  }

  /**
   * Totally 5 tsfiles<br>
   * file 0, file 2 and file 4 has d0 ~ d1, time range is 0 ~ 99, 200 ~ 299, 400 ~ 499<br>
   * file 1, file 3 has d0 ~ d2, time range is 100 ~ 199, 300 ~ 399<br>
   * delete d2 in time range 50 ~ 150 and 150 ~ 450. Therefore, only file 1 and file 3 has mods.
   */
  @Test
  public void testDeleteDataNotInFile()
      throws IllegalPathException, WriteProcessException, InterruptedException, IOException {
    for (int i = 0; i < 5; i++) {
      if (i % 2 == 0) {
        for (int d = 0; d < 2; d++) {
          for (int count = i * 100; count < i * 100 + 100; count++) {
            TSRecord record = new TSRecord(count, "root.vehicle.d" + d);
            record.addTuple(
                DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(count)));
            dataRegion.insert(buildInsertRowNodeByTSRecord(record));
          }
        }
      } else {
        for (int d = 0; d < 3; d++) {
          for (int count = i * 100; count < i * 100 + 100; count++) {
            TSRecord record = new TSRecord(count, "root.vehicle.d" + d);
            record.addTuple(
                DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(count)));
            dataRegion.insert(buildInsertRowNodeByTSRecord(record));
          }
        }
      }
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    // delete root.vehicle.d2.s0 data in the second file
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d2.s0"), 50, 150, 0);

    // delete root.vehicle.d2.s0 data in the third file
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d2.s0"), 150, 450, 0);

    for (int i = 0; i < dataRegion.getSequenceFileList().size(); i++) {
      TsFileResource resource = dataRegion.getSequenceFileList().get(i);
      if (i == 1) {
        Assert.assertTrue(resource.getModFile().exists());
        Assert.assertEquals(2, resource.getModFile().getModifications().size());
      } else if (i == 3) {
        Assert.assertTrue(resource.getModFile().exists());
        Assert.assertEquals(1, resource.getModFile().getModifications().size());
      } else {
        Assert.assertFalse(resource.getModFile().exists());
      }
    }

    List<DataRegion> dataRegions = StorageEngine.getInstance().getAllDataRegions();
    List<DataRegion> regionsToBeDeleted = new ArrayList<>();
    for (DataRegion region : dataRegions) {
      if (region.getDatabaseName().equals(database)) {
        regionsToBeDeleted.add(region);
      }
    }
    for (DataRegion region : regionsToBeDeleted) {
      StorageEngine.getInstance()
          .deleteDataRegion(new DataRegionId(Integer.parseInt(region.getDataRegionIdString())));
    }
    Thread.sleep(500);

    for (TsFileResource resource : dataRegion.getSequenceFileList()) {
      Assert.assertFalse(resource.getTsFile().exists());
    }
  }

  @Test
  public void testDeleteDataNotInFlushingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 0; j < 100; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    // delete data which is in memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d2.s0"), 50, 70, 0);

    // delete data which is not in memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.getModFile().exists());
  }

  @Test
  public void testDeleteDataInSeqFlushingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    // delete data which is not in flushing memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 99, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    // delete data which is in flushing memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 100, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 150, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 100, 190, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertTrue(tsFileResource.getModFile().exists());
    Assert.assertEquals(3, tsFileResource.getModFile().getModifications().size());
  }

  @Test
  public void testDeleteDataInUnSeqFlushingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    // delete data which is not in work memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 99, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    // delete data which is in work memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 100, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 150, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 100, 190, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.getModFile().exists());

    // insert unseq data points
    for (int j = 50; j < 100; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    // delete data which is not in work memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 200, 299, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    // delete data which is in work memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 80, 85, 0);

    Assert.assertFalse(tsFileResource.getModFile().exists());

    tsFileResource = dataRegion.getTsFileManager().getTsFileList(false).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    // delete data which is not in flushing memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 0, 49, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 100, 200, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    // delete data which is in flushing memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 25, 50, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 80, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 99, 150, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertTrue(tsFileResource.getModFile().exists());
    Assert.assertEquals(3, tsFileResource.getModFile().getModifications().size());
  }

  @Test
  public void testDeleteDataInSeqWorkingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, "root.vehicle.d0");
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, "root.vehicle.d199");
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    // delete data which is not in working memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 50, 99, 0);
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d200.s0"), 50, 70, 0);

    // delete data which is in working memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d199.*"), 50, 500, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.getModFile().exists());
    Assert.assertFalse(
        tsFileResource.getDevices().contains(new PlainDeviceID("root.vehicle.d199")));
  }

  @Test
  public void testFlushingEmptyMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    // delete all data which is in flushing memtable
    dataRegion.deleteByDevice(new PartialPath("root.vehicle.d0.s0"), 100, 200, 0);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.getModFile().exists());
    Assert.assertFalse(dataRegion.getTsFileManager().contains(tsFileResource, true));
    Assert.assertFalse(
        dataRegion.getWorkSequenceTsFileProcessors().contains(tsFileResource.getProcessor()));
  }

  public static class DummyDataRegion extends DataRegion {

    public DummyDataRegion(String systemInfoDir, String databaseName) throws DataRegionException {
      super(systemInfoDir, "0", new TsFileFlushPolicy.DirectFlushPolicy(), databaseName);
    }
  }

  private interface TsFileProcessorSupplier {
    TsFileProcessor get(long timePartitionId, boolean sequence) throws WriteProcessException;
  }

  private static class HookedDataRegion extends DummyDataRegion {
    private TsFileProcessorSupplier tsFileProcessorSupplier;

    private HookedDataRegion(String systemInfoDir, String databaseName) throws DataRegionException {
      super(systemInfoDir, databaseName);
    }

    private void setTsFileProcessorSupplier(TsFileProcessorSupplier tsFileProcessorSupplier) {
      this.tsFileProcessorSupplier = tsFileProcessorSupplier;
    }

    @Override
    protected TsFileProcessor getOrCreateTsFileProcessor(long timeRangeId, boolean sequence)
        throws WriteProcessException {
      if (tsFileProcessorSupplier != null) {
        return tsFileProcessorSupplier.get(timeRangeId, sequence);
      }
      return super.getOrCreateTsFileProcessor(timeRangeId, sequence);
    }
  }

  // -- test for deleting data directly
  // -- delete data and file only when:
  // 1. tsfile is closed
  // 2. tsfile is not compating
  // 3. tsfile's start time and end time must be a subinterval
  // of the given time range.

  @Test
  public void testDeleteDataDirectlyWritesModsDuringHistoricalExtraction() throws Exception {
    for (int timestamp = 100; timestamp < 110; timestamp++) {
      TSRecord record = new TSRecord(timestamp, deviceId);
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(timestamp)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final PartialPath path = new PartialPath("root.vehicle.d0.**");
    final ExecutorService executor =
        Executors.newSingleThreadExecutor(
            task -> {
              final Thread thread = new Thread(task, "historical-extraction-delete-test");
              thread.setDaemon(true);
              return thread;
            });
    dataRegion.getTsFileManager().lockForHistoricalTsFileExtraction();
    try {
      final Future<?> deletion =
          executor.submit(
              () -> {
                try {
                  dataRegion.deleteDataDirectly(path, 100, 109, 0);
                } catch (final IOException | WriteProcessRejectException e) {
                  throw new RuntimeException(e);
                }
              });
      deletion.get(1, TimeUnit.MINUTES);
    } finally {
      dataRegion.getTsFileManager().unlockForHistoricalTsFileExtraction();
      executor.shutdown();
      Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    Assert.assertTrue(resource.getTsFile().exists());
    Assert.assertTrue(resource.getModFile().exists());
  }

  @Test
  public void testDeleteDataDirectlySeqWriteModsOrDeleteFiles()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    // delete data in work mem, no mods.
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 50, 100, 0);
    Assert.assertTrue(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.getModFile().exists());

    dataRegion.syncCloseAllWorkingTsFileProcessors();

    // delete data in closed file, but time not match
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 100, 120, 0);
    Assert.assertTrue(tsFileResource.getTsFile().exists());
    Assert.assertTrue(tsFileResource.getModFile().exists());

    // delete data in closed file, and time all match
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 100, 199, 0);
    Assert.assertFalse(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.getModFile().exists());
  }

  @Test
  public void testDeleteDataDirectlyUnseqWriteModsOrDeleteFiles()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResourceSeq = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    for (int j = 30; j < 100; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    dataRegion.syncCloseWorkingTsFileProcessors(true);
    TsFileResource tsFileResourceUnSeq = dataRegion.getTsFileManager().getTsFileList(false).get(0);

    Assert.assertTrue(tsFileResourceSeq.getTsFile().exists());
    Assert.assertTrue(tsFileResourceUnSeq.getTsFile().exists());

    // already closed, will have a mods file.
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 40, 60, 0);
    // not close yet, just delete in memory.
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 140, 160, 0);

    // delete data in mem table, there is no mods
    Assert.assertTrue(tsFileResourceSeq.getTsFile().exists());
    Assert.assertTrue(tsFileResourceUnSeq.getTsFile().exists());
    Assert.assertTrue(tsFileResourceSeq.getModFile().exists());
    Assert.assertFalse(tsFileResourceUnSeq.getModFile().exists());
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 40, 80, 0);
    Assert.assertTrue(tsFileResourceUnSeq.getTsFile().exists());
    Assert.assertTrue(tsFileResourceUnSeq.getModFile().exists());

    // seq file and unseq file have data file and mod file now,
    // this deletion will remove data file and mod file.
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 30, 100, 0);
    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 100, 199, 0);

    Assert.assertFalse(tsFileResourceSeq.getTsFile().exists());
    Assert.assertFalse(tsFileResourceUnSeq.getTsFile().exists());
    Assert.assertFalse(tsFileResourceSeq.getModFile().exists());
    Assert.assertFalse(tsFileResourceUnSeq.getModFile().exists());
  }

  @Test
  public void testDeleteDataWithMetricUpdate()
      throws IllegalPathException, IOException, WriteProcessException {
    int modFileNumWhenTestStart = FileMetrics.getInstance().getModFileNum();
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (TsFileResource resource : dataRegion.getTsFileManager().getTsFileList(true)) {
      resource.setStatusForTest(TsFileResourceStatus.COMPACTING);
    }

    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 101, 200, 0);

    for (int j = 200; j < 300; j++) {
      TSRecord record = new TSRecord(j, deviceId);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    dataRegion.deleteDataDirectly(new PartialPath("root.vehicle.d0.**"), 201, 300, 0);

    Assert.assertEquals(
        dataRegion.getTsFileManager().getTsFileList(true).size() + modFileNumWhenTestStart,
        FileMetrics.getInstance().getModFileNum());
  }

  @Test
  public void testFullFlushWaitsForRunningOrdinaryAsyncFlush() throws Exception {
    final CountDownLatch ordinaryFlushBlocked = new CountDownLatch(1);
    final CountDownLatch allowOrdinaryFlush = new CountDownLatch(1);
    final CountDownLatch fullFlushStarted = new CountDownLatch(1);
    dataRegion.setCustomFlushListeners(
        Collections.singletonList(
            new FlushListener() {
              @Override
              public void onMemTableFlushStarted(final IMemTable memTable) {
                // Do nothing.
              }

              @Override
              public void onMemTableFlushed(final IMemTable memTable) {
                ordinaryFlushBlocked.countDown();
                try {
                  allowOrdinaryFlush.await();
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              }
            }));

    final TSRecord record = new TSRecord(100, deviceId);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(100)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    final TsFileProcessor tsFileProcessor =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
    final TsFileResource tsFileResource = tsFileProcessor.getTsFileResource();

    final CompletableFuture<Void> fullFlushFuture;
    try {
      tsFileProcessor.asyncFlush();
      Assert.assertTrue(ordinaryFlushBlocked.await(30, TimeUnit.SECONDS));
      Assert.assertTrue(tsFileProcessor.isManagedByFlushManager());
      fullFlushFuture =
          CompletableFuture.runAsync(
              () -> {
                fullFlushStarted.countDown();
                try {
                  dataRegion.syncCloseAllWorkingAndClosingTsFileProcessors();
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new CompletionException(e);
                } catch (final ExecutionException e) {
                  throw new CompletionException(e);
                }
              });

      Assert.assertTrue(fullFlushStarted.await(30, TimeUnit.SECONDS));
      Assert.assertThrows(
          TimeoutException.class, () -> fullFlushFuture.get(200, TimeUnit.MILLISECONDS));
      Assert.assertFalse(tsFileProcessor.alreadyMarkedClosing());
      Assert.assertFalse(tsFileResource.isClosed());
    } finally {
      allowOrdinaryFlush.countDown();
    }

    fullFlushFuture.get(30, TimeUnit.SECONDS);
    Assert.assertTrue(tsFileResource.isClosed());
    Assert.assertFalse(dataRegion.getWorkSequenceTsFileProcessors().contains(tsFileProcessor));
  }

  @Test
  public void testFullFlushDoesNotChaseProcessorCreatedAfterSnapshot() throws Exception {
    final CountDownLatch closeListenerBlocked = new CountDownLatch(1);
    final CountDownLatch allowCloseListener = new CountDownLatch(1);
    dataRegion.setCustomCloseFileListeners(
        Collections.singletonList(
            processor -> {
              closeListenerBlocked.countDown();
              try {
                allowCloseListener.await();
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TsFileProcessorException(e);
              }
            }));

    final TSRecord firstRecord = new TSRecord(100, deviceId);
    firstRecord.addTuple(
        DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(100)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(firstRecord));
    final TsFileProcessor initialProcessor =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next();

    final CompletableFuture<Void> fullFlushFuture =
        CompletableFuture.runAsync(
            () -> {
              try {
                dataRegion.syncCloseAllWorkingAndClosingTsFileProcessors();
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
              } catch (final ExecutionException e) {
                throw new CompletionException(e);
              }
            });

    TsFileProcessor replacementProcessor;
    try {
      Assert.assertTrue(closeListenerBlocked.await(30, TimeUnit.SECONDS));
      final TSRecord secondRecord = new TSRecord(101, deviceId);
      secondRecord.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(101)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(secondRecord));
      replacementProcessor = dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
      Assert.assertNotSame(initialProcessor, replacementProcessor);
    } finally {
      allowCloseListener.countDown();
    }

    fullFlushFuture.get(30, TimeUnit.SECONDS);
    Assert.assertTrue(dataRegion.getWorkSequenceTsFileProcessors().contains(replacementProcessor));
    Assert.assertFalse(replacementProcessor.alreadyMarkedClosing());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testFullFlushWaitsForAlreadyClosingProcessor() throws Exception {
    TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Future<?> closeFuture = Mockito.mock(Future.class);
    CountDownLatch waitStarted = new CountDownLatch(1);
    CountDownLatch allowClose = new CountDownLatch(1);
    Field closingProcessorsField =
        DataRegion.class.getDeclaredField("closingSequenceTsFileProcessor");
    closingProcessorsField.setAccessible(true);
    Set<TsFileProcessor> closingProcessors =
        (Set<TsFileProcessor>) closingProcessorsField.get(dataRegion);
    Field closeDatabaseConditionField = DataRegion.class.getDeclaredField("closeDatabaseCondition");
    closeDatabaseConditionField.setAccessible(true);
    Object closeDatabaseCondition = closeDatabaseConditionField.get(dataRegion);

    Mockito.doReturn(closeFuture).when(processor).getCloseFuture();
    Mockito.when(closeFuture.get())
        .thenAnswer(
            invocation -> {
              waitStarted.countDown();
              Assert.assertTrue(allowClose.await(10, TimeUnit.SECONDS));
              closingProcessors.remove(processor);
              synchronized (closeDatabaseCondition) {
                closeDatabaseCondition.notifyAll();
              }
              return null;
            });

    closingProcessors.add(processor);

    CompletableFuture<Void> syncCloseTask = null;
    try {
      syncCloseTask =
          CompletableFuture.runAsync(
              () -> {
                try {
                  dataRegion.syncCloseAllWorkingAndClosingTsFileProcessors();
                } catch (final InterruptedException | ExecutionException e) {
                  throw new CompletionException(e);
                }
              });
      Assert.assertTrue(waitStarted.await(10, TimeUnit.SECONDS));
      Assert.assertFalse(syncCloseTask.isDone());
      allowClose.countDown();
      syncCloseTask.get(10, TimeUnit.SECONDS);
    } finally {
      allowClose.countDown();
      closingProcessors.remove(processor);
      synchronized (closeDatabaseCondition) {
        closeDatabaseCondition.notifyAll();
      }
      if (syncCloseTask != null) {
        syncCloseTask.get(10, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSyncCloseWaitsForAlreadyClosingProcessor() throws Exception {
    TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Future<?> closeFuture = Mockito.mock(Future.class);
    CountDownLatch waitStarted = new CountDownLatch(1);
    CountDownLatch allowClose = new CountDownLatch(1);
    Mockito.doReturn(closeFuture).when(processor).getCloseFuture();
    Mockito.when(closeFuture.get())
        .thenAnswer(
            invocation -> {
              waitStarted.countDown();
              Assert.assertTrue(allowClose.await(10, TimeUnit.SECONDS));
              return null;
            });

    Field closingProcessorsField =
        DataRegion.class.getDeclaredField("closingSequenceTsFileProcessor");
    closingProcessorsField.setAccessible(true);
    Set<TsFileProcessor> closingProcessors =
        (Set<TsFileProcessor>) closingProcessorsField.get(dataRegion);
    closingProcessors.add(processor);

    CompletableFuture<Void> syncCloseTask = null;
    try {
      syncCloseTask = CompletableFuture.runAsync(dataRegion::syncCloseAllWorkingTsFileProcessors);
      Assert.assertTrue(waitStarted.await(10, TimeUnit.SECONDS));
      Assert.assertFalse(syncCloseTask.isDone());
      allowClose.countDown();
      syncCloseTask.get(10, TimeUnit.SECONDS);
    } finally {
      allowClose.countDown();
      closingProcessors.remove(processor);
      if (syncCloseTask != null) {
        syncCloseTask.get(10, TimeUnit.SECONDS);
      }
    }
  }
}
