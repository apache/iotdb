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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.ShutdownException;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.statemachine.dataregion.DataExecutionVisitor;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsOfOneDeviceNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.ICompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.impl.FastCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSerialID;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerSpaceCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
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
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.SchemaDeletionModProgress;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate.NOP;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.ModificationFileV1;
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
import org.apache.iotdb.db.storageengine.load.LoadTsFileManager;
import org.apache.iotdb.db.storageengine.load.metrics.LoadTsFileCostMetricsSet;
import org.apache.iotdb.db.storageengine.rescon.memory.MemTableManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionManager;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryBlock;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.mpp.rpc.thrift.TDropTableModProgress;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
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
import java.util.Map;
import java.util.Optional;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils.genInsertRowNode;
import static org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils.genInsertTabletNode;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;

public class DataRegionTest {
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();
  private static final Logger logger = LoggerFactory.getLogger(DataRegionTest.class);

  private String database = "root.vehicle.d0";
  private String systemDir = TestConstant.OUTPUT_DATA_DIR.concat("info");
  private String deviceId = "root.vehicle.d0";

  private IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId);
  private String measurementId = "s0";

  private NonAlignedFullPath nonAlignedFullPath =
      new NonAlignedFullPath(device, new MeasurementSchema(measurementId, TSDataType.INT32));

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
    DataNodeTableCache.getInstance()
        .preUpdateTable(dataRegion.getDatabaseName(), StatementTestUtils.genTsTable(), null);
    DataNodeTableCache.getInstance()
        .commitUpdateTable(
            dataRegion.getDatabaseName(), StatementTestUtils.tableName(), null, null);
  }

  @After
  public void tearDown() throws Exception {
    if (dataRegion != null) {
      dataRegion.syncDeleteDataFiles();
      StorageEngine.getInstance().deleteDataRegion(new DataRegionId(0));
    }
    TreeDeviceSchemaCacheManager.getInstance().cleanUp();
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
  public void testLoadInstallationRetainsOrDeletesTheCompleteSourceGroup() throws Exception {
    for (boolean deleteOrigin : new boolean[] {false, true}) {
      for (int modsVersion : new int[] {0, 1, 2}) {
        final boolean withMods = modsVersion != 0;
        final File sourceDir =
            new File(
                TestConstant.OUTPUT_DATA_DIR, "load-source-" + deleteOrigin + "-" + modsVersion);
        Files.createDirectories(sourceDir.toPath());
        final File source = new File(sourceDir, "1-1-0-0.tsfile");
        final MeasurementSchema schema = new MeasurementSchema(measurementId, TSDataType.INT32);
        try (TsFileWriter writer = new TsFileWriter(source)) {
          writer.registerAlignedTimeseries(deviceId, Collections.singletonList(schema));
          final Tablet tablet = new Tablet(deviceId, Collections.singletonList(schema), 3);
          for (int row = 0; row < 3; row++) {
            tablet.addTimestamp(row, row + 1L);
            tablet.addValue(row, measurementId, row);
          }
          writer.writeAligned(tablet);
        }
        final TsFileResource resource = Mockito.spy(new TsFileResource(source));
        resource.setStatus(TsFileResourceStatus.NORMAL);
        resource.updateStartTime(device, 1);
        resource.updateEndTime(device, 3);
        resource.setLastValues(Collections.emptyMap());
        resource.serialize();
        final File sourceMods =
            modsVersion == 1
                ? ModificationFileV1.getNormalMods(source)
                : ModificationFile.getExclusiveMods(source);
        if (modsVersion == 1) {
          try (ModificationFileV1 mods = ModificationFileV1.getNormalMods(resource)) {
            mods.write(
                new Deletion(
                    new MeasurementPath(deviceId + "." + measurementId), Long.MAX_VALUE, 2, 2));
          }
        } else if (withMods) {
          try (ModificationFile mods = resource.getExclusiveModFile()) {
            mods.write(
                new TreeDeletionEntry(new MeasurementPath(deviceId + "." + measurementId), 2, 2));
          }
        }
        // Exercise rebinding even when the source handle was cached before installation.
        resource.getExclusiveModFile();
        final byte[] data = Files.readAllBytes(source.toPath());
        final byte[] deletions = withMods ? Files.readAllBytes(sourceMods.toPath()) : null;
        final File sourceResource = new File(source + TsFileResource.RESOURCE_SUFFIX);
        final File savedResource = new File(sourceDir, "saved-resource");
        Files.move(sourceResource.toPath(), savedResource.toPath());
        try {
          final LoadFileException failure =
              Assert.assertThrows(
                  LoadFileException.class,
                  () ->
                      dataRegion.loadNewTsFile(
                          resource, deleteOrigin, false, true, Optional.empty()));
          Assert.assertTrue(
              failure.getMessage(),
              failure.getMessage().contains(sourceResource.getAbsolutePath()));
          final File rejectedTarget = resource.getTsFile();
          Assert.assertNotEquals(source.getAbsolutePath(), rejectedTarget.getAbsolutePath());
          Assert.assertFalse(rejectedTarget.exists());
          Assert.assertFalse(new File(rejectedTarget + ".load-pending").exists());
          Assert.assertFalse(new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).exists());
          Assert.assertFalse(ModificationFile.getExclusiveMods(rejectedTarget).exists());
          Assert.assertArrayEquals(data, Files.readAllBytes(source.toPath()));
          Assert.assertEquals(withMods, sourceMods.exists());
        } finally {
          Files.move(savedResource.toPath(), sourceResource.toPath());
          resource.setFile(source);
        }
        final int modFilesBeforeLoad = FileMetrics.getInstance().getModFileNum();
        final long modSizeBeforeLoad = FileMetrics.getInstance().getModFileSize();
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
                () ->
                    dataRegion.loadNewTsFile(
                        resource, deleteOrigin, false, true, Optional.empty()));
            rejectedTarget = resource.getTsFile();
            Assert.assertTrue(rejectedTarget.isDirectory());
            Assert.assertTrue(new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).isFile());
            Assert.assertTrue(ModificationFile.getExclusiveMods(rejectedTarget).isFile());
            Assert.assertFalse(new File(rejectedTarget + ".load-pending").exists());
            Assert.assertEquals(modFilesBeforeLoad, FileMetrics.getInstance().getModFileNum());
            Assert.assertEquals(modSizeBeforeLoad, FileMetrics.getInstance().getModFileSize());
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
              Files.deleteIfExists(ModificationFileV1.getNormalMods(rejectedTarget).toPath());
              Files.deleteIfExists(ModificationFile.getExclusiveMods(rejectedTarget).toPath());
            }
            resource.setFile(source);
          }
        }
        if (modsVersion == 1) {
          Mockito.doAnswer(
                  invocation -> {
                    invocation.callRealMethod();
                    throw new IOException("injected conversion completion failure");
                  })
              .when(resource)
              .upgradeModFile(Mockito.isNull(), Mockito.anyBoolean());
          try {
            final LoadFileException failure =
                Assert.assertThrows(
                    LoadFileException.class,
                    () ->
                        dataRegion.loadNewTsFile(
                            resource, deleteOrigin, false, true, Optional.empty()));
            Assert.assertTrue(
                failure.getMessage().contains("injected conversion completion failure"));
            final File rejectedTarget = resource.getTsFile();
            Assert.assertFalse(rejectedTarget.exists());
            Assert.assertFalse(new File(rejectedTarget + ".load-pending").exists());
            Assert.assertFalse(new File(rejectedTarget + TsFileResource.RESOURCE_SUFFIX).exists());
            Assert.assertFalse(ModificationFileV1.getNormalMods(rejectedTarget).exists());
            Assert.assertFalse(ModificationFile.getExclusiveMods(rejectedTarget).exists());
            Assert.assertEquals(modFilesBeforeLoad, FileMetrics.getInstance().getModFileNum());
            Assert.assertEquals(modSizeBeforeLoad, FileMetrics.getInstance().getModFileSize());
            Assert.assertArrayEquals(data, Files.readAllBytes(source.toPath()));
            Assert.assertArrayEquals(deletions, Files.readAllBytes(sourceMods.toPath()));
            Assert.assertTrue(sourceResource.isFile());
          } finally {
            Mockito.doCallRealMethod()
                .when(resource)
                .upgradeModFile(Mockito.isNull(), Mockito.anyBoolean());
            resource.setFile(source);
          }
        }
        // Failed publication leaves the LOAD input available for the retry.
        Assert.assertNotNull(resource.getLastValues());
        dataRegion.loadNewTsFile(resource, deleteOrigin, false, true, Optional.empty());
        Assert.assertNull(resource.getLastValues());
        final File installed = resource.getTsFile();
        Assert.assertArrayEquals(data, Files.readAllBytes(installed.toPath()));
        Assert.assertTrue(new File(installed + TsFileResource.RESOURCE_SUFFIX).isFile());
        Assert.assertFalse(new File(installed + ".load-pending").exists());
        final File installedMods = ModificationFile.getExclusiveMods(installed);
        Assert.assertEquals(
            installedMods.getCanonicalFile(),
            resource.getExclusiveModFile().getFile().getCanonicalFile());
        Assert.assertEquals(withMods ? 1 : 0, resource.getExclusiveModFile().getAllMods().size());
        Assert.assertEquals(withMods, installedMods.exists());
        Assert.assertFalse(ModificationFileV1.getNormalMods(installed).exists());
        Assert.assertEquals(
            modFilesBeforeLoad + (withMods ? 1 : 0), FileMetrics.getInstance().getModFileNum());
        Assert.assertEquals(
            modSizeBeforeLoad + installedMods.length(), FileMetrics.getInstance().getModFileSize());
        if (modsVersion == 2) {
          Assert.assertArrayEquals(deletions, Files.readAllBytes(installedMods.toPath()));
        }
        Assert.assertEquals(!deleteOrigin, source.exists());
        Assert.assertEquals(
            !deleteOrigin, new File(source + TsFileResource.RESOURCE_SUFFIX).exists());
        Assert.assertEquals(withMods && !deleteOrigin, sourceMods.exists());
      }
    }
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
          writer.registerAlignedTimeseries(deviceId, Collections.singletonList(schema));
          final Tablet tablet = new Tablet(deviceId, Collections.singletonList(schema), 1);
          tablet.addTimestamp(0, 1);
          tablet.addValue(0, measurementId, 42);
          writer.writeAligned(tablet);
        }
        final TsFileResource resource = new TsFileResource(source);
        resource.setStatus(TsFileResourceStatus.NORMAL);
        resource.updateStartTime(device, 1);
        resource.updateEndTime(device, 1);
        resource.serialize();
        final byte[] sourceBytes = Files.readAllBytes(source.toPath());
        Assert.assertTrue(sourceBytes.length > 0);
        // acquire records the same byte count in this counter, without a timing-based assertion.
        final Counter counter = Mockito.mock(Counter.class);
        counterField.set(metrics, counter);

        dataRegion.loadNewTsFile(resource, deleteOrigin, false, true, Optional.empty());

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
      setMemoryAdmissionTestThreshold(
          "FLUSH_THRESHOLD", (double) memoryBefore - selected.getWorkMemTableRamCost() / 2);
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
        for (WriteMemoryBlock block : regionInfo.getWriteMemoryManager().getMemoryBlocks()) {
          Assert.assertEquals(0, block.getReservedMemoryInBytes());
        }
        Assert.assertFalse(systemInfo.isRejected());
      } finally {
        dataRegion.writeUnlock();
      }

      // A later write still reuses the small current MemTable instead of creating another file.
      insertMemoryAdmissionTestRow(partitionInterval + 130, 130);
      Assert.assertSame(currentMemTable, current.getWorkMemTable());
      Assert.assertEquals(3, dataRegion.getTsFileManager().getTsFileList(true).size());
      dataRegion.syncCloseAllWorkingAndClosingTsFileProcessors();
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
      systemInfo.loadWriteMemory();
      config.setMaxWaitingTimeWhenInsertBlocked(originalWait);
      config.setCheckPeriodWhenInsertBlocked(originalPeriod);
      config.setEnableSeparateData(originalSeparateData);
    }
  }

  private void insertMemoryAdmissionTestRow(long time, int value) throws Exception {
    final TSRecord record = new TSRecord(deviceId, time);
    record.addTuple(
        DataPoint.getDataPoint(TSDataType.INT32, measurementId, Integer.toString(value)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
  }

  private void setMemoryAdmissionTestThreshold(String name, Object value) throws Exception {
    final Field field = SystemInfo.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(SystemInfo.getInstance(), value);
  }

  @Test
  public void testSnapshotAfterDeletingUnflushedData() throws Exception {
    dataRegion.setAllowCompaction(false);
    TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    Assert.assertFalse(resource.isClosed());
    MeasurementPath path = new MeasurementPath(deviceId, measurementId);
    dataRegion.deleteByDevice(
        path,
        new DeleteDataNode(
            new PlanNodeId("delete"),
            Collections.singletonList(path),
            Long.MIN_VALUE,
            Long.MAX_VALUE));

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
  public void testUnseqUnsealedDelete()
      throws WriteProcessException, IOException, MetadataException {
    TSRecord record = new TSRecord(deviceId, 10000);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 1; j <= 10; j++) {
      record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseWorkingTsFileProcessors(false);

    for (int j = 11; j <= 20; j++) {
      record = new TSRecord(deviceId, j);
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

    MeasurementPath path = new MeasurementPath(deviceId, measurementId);
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 0, 15L);
    dataRegion.deleteByDevice(new MeasurementPath(deviceId, measurementId), deleteDataNode1);

    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();
    for (TsFileProcessor tsfileProcessor : dataRegion.getWorkUnsequenceTsFileProcessors()) {
      tsfileProcessor.query(
          Collections.singletonList(IFullPath.convertToIFullPath(fullPath)),
          EnvironmentUtils.TEST_QUERY_CONTEXT,
          tsfileResourcesForQuery,
          null);
    }

    Assert.assertEquals(1, tsfileResourcesForQuery.size());
    List<ReadOnlyMemChunk> memChunks =
        tsfileResourcesForQuery.get(0).getReadOnlyMemChunk(IFullPath.convertToIFullPath(fullPath));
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
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create(deviceId);
    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(
                new NonAlignedFullPath(
                    device, new MeasurementSchema(measurementId, TSDataType.INT32))),
            device,
            context,
            null,
            null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  // Flush and force failures must retain the unsealed file path for WAL replay after restart.
  @Test
  public void testTsFileForceFailurePreservesFileForWalRecovery() throws Exception {
    assertFlushFailurePreservesFileForWalRecovery(false);
  }

  // A failure while writing flush metadata must follow the same recovery path as a force failure.
  @Test
  public void testTsFileFlushFailurePreservesFileForWalRecovery() throws Exception {
    assertFlushFailurePreservesFileForWalRecovery(true);
  }

  private void assertFlushFailurePreservesFileForWalRecovery(boolean failDuringFlush)
      throws Exception {
    WALMode originalWalMode = config.getWalMode();
    config.setWalMode(WALMode.SYNC);
    try {
      TSRecord record = new TSRecord(deviceId, 1);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "1"));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      TsFileProcessor processor = dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
      TsFileResource resource = processor.getTsFileResource();
      File tsFile = resource.getTsFile();

      Field processorWriterField = TsFileProcessor.class.getDeclaredField("writer");
      processorWriterField.setAccessible(true);
      RestorableTsFileIOWriter processorWriter =
          (RestorableTsFileIOWriter) processorWriterField.get(processor);
      if (failDuringFlush) {
        RestorableTsFileIOWriter failingWriter = Mockito.spy(processorWriter);
        Mockito.doThrow(new IOException("injected TsFile flush failure"))
            .when(failingWriter)
            .writePlanIndices();
        processorWriterField.set(processor, failingWriter);
      } else {
        TsFileOutput failingOutput = Mockito.spy(processorWriter.getTsFileOutput());
        Mockito.doThrow(new IOException("injected TsFile force failure"))
            .when(failingOutput)
            .force();
        Field outputField = TsFileIOWriter.class.getDeclaredField("out");
        outputField.setAccessible(true);
        outputField.set(processorWriter, failingOutput);
      }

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
          new UnsealedTsFileRecoverPerformer(
              new TsFileResource(tsFile), true, false, ignored -> {});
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
  public void testRelationalTabletWriteAndSyncClose()
      throws QueryProcessException, WriteProcessException {
    RelationalInsertTabletNode insertTabletNode1 = genInsertTabletNode(10, 0);
    dataRegion.insertTablet(insertTabletNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    RelationalInsertTabletNode insertTabletNode2 = genInsertTabletNode(10, 10);
    dataRegion.insertTablet(insertTabletNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    String measurementName = "m1";
    MeasurementSchema measurementSchema = new MeasurementSchema(measurementName, TSDataType.DOUBLE);
    final IDeviceID deviceID1 = insertTabletNode1.getDeviceID(0);
    final IDeviceID deviceID2 = insertTabletNode2.getDeviceID(0);

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(
                new AlignedFullPath(
                    deviceID1,
                    Collections.singletonList(measurementName),
                    Collections.singletonList(measurementSchema))),
            deviceID1,
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());

    queryDataSource =
        dataRegion.query(
            Collections.singletonList(
                new AlignedFullPath(
                    deviceID2,
                    Collections.singletonList(measurementName),
                    Collections.singletonList(measurementSchema))),
            deviceID2,
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testRelationRowWriteAndSyncClose()
      throws QueryProcessException, WriteProcessException {
    RelationalInsertRowNode insertNode1 = genInsertRowNode(0);
    dataRegion.insert(insertNode1);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    RelationalInsertRowNode insertRowNode2 = genInsertRowNode(10);
    dataRegion.insert(insertRowNode2);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    String measurementName = "m1";
    MeasurementSchema measurementSchema = new MeasurementSchema(measurementName, TSDataType.DOUBLE);
    final IDeviceID deviceID1 = insertNode1.getDeviceID();
    final IDeviceID deviceID2 = insertRowNode2.getDeviceID();

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(
                new AlignedFullPath(
                    deviceID1,
                    Collections.singletonList(measurementName),
                    Collections.singletonList(measurementSchema))),
            deviceID1,
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());

    queryDataSource =
        dataRegion.query(
            Collections.singletonList(
                new AlignedFullPath(
                    deviceID2,
                    Collections.singletonList(measurementName),
                    Collections.singletonList(measurementSchema))),
            deviceID2,
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  // The second sorted Tablet overlaps the first flush through timestamp 99 and continues to 149.
  // The overlapping prefix must be unsequence and the newer suffix sequence.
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

    for (int r = 50; r < 150; r++) {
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(2, queryDataSource.getSeqResources().size());
    Assert.assertEquals(1, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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
    assertTrue(SystemInfo.getInstance().getTotalMemTableSize() > 0);
    dataRegion.syncDeleteDataFiles();
    Assert.assertEquals(0, SystemInfo.getInstance().getTotalMemTableSize());

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testSeqAndUnSeqSyncClose()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    Assert.assertEquals(10, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testAllMeasurementsFailedRecordSeqAndUnSeqSyncClose()
      throws WriteProcessException, QueryProcessException, IllegalPathException {
    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.markFailedMeasurement(0);
      rowNode.setFailedMeasurementNumber(1);
      dataRegion.insert(rowNode);
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      InsertRowNode rowNode = buildInsertRowNodeByTSRecord(record);
      rowNode.markFailedMeasurement(0);
      rowNode.setFailedMeasurementNumber(1);
      dataRegion.insert(rowNode);
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);
    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      assertTrue(resource.isClosed());
    }
  }

  @Test
  public void testDisableSeparateDataForInsertRowPlan()
      throws WriteProcessException, QueryProcessException, IllegalPathException, IOException {
    boolean defaultValue = config.isEnableSeparateData();
    config.setEnableSeparateData(false);

    for (int j = 21; j <= 30; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    QueryDataSource queryDataSource =
        dataRegion.query(
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);
    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(20, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      assertTrue(resource.isClosed());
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);

    Assert.assertEquals(0, queryDataSource.getSeqResources().size());
    Assert.assertEquals(2, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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
      TSRecord record = new TSRecord("root.Rows", time[i]);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(i)));
      nodes.add(buildInsertRowNodeByTSRecord(record));
      indexList.add(i);
    }
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);
    dataRegion1.insert(insertRowsNode);
    dataRegion1.syncCloseAllWorkingTsFileProcessors();
    IDeviceID tmpDeviceId = IDeviceID.Factory.DEFAULT_FACTORY.create("root.Rows");
    QueryDataSource queryDataSource =
        dataRegion1.query(
            Collections.singletonList(
                new NonAlignedFullPath(
                    tmpDeviceId, new MeasurementSchema(measurementId, TSDataType.INT32))),
            tmpDeviceId,
            context,
            null,
            null);
    Assert.assertEquals(1, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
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

    final TSRecord record = new TSRecord("root.fail_row", 1);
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
        .insertRows(any(InsertRowsNode.class), any(long[].class));
    Mockito.when(processor.shouldFlush()).thenReturn(false);
    Mockito.when(processor.isSequence()).thenReturn(true);
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);

    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> nodes = new ArrayList<>();
    for (long time : new long[] {1, 2}) {
      final TSRecord record = new TSRecord("root.fail_rows", time);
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
  public void testInsertRowsTypeRetryKeepsSuccessfulFragments() throws Exception {
    assertInsertRowsTypeRetryKeepsSuccessfulFragments(false);
  }

  @Test
  public void testInsertRowsOfOneDeviceTypeRetryKeepsSuccessfulFragments() throws Exception {
    assertInsertRowsTypeRetryKeepsSuccessfulFragments(true);
  }

  // A retry flush may advance the partition watermark again, so reclassify every unprocessed row.
  @Test
  public void testInsertRowsRetryReclassifiesAfterFlushTimeAdvance() throws Exception {
    assertInsertRowsRetryReclassifiesAfterFlushTimeAdvance(false);
  }

  // The one-device batch retry must also rebuild its remaining groups after another flush advances
  // the watermark.
  @Test
  public void testInsertRowsOfOneDeviceRetryReclassifiesAfterFlushTimeAdvance() throws Exception {
    assertInsertRowsRetryReclassifiesAfterFlushTimeAdvance(true);
  }

  // Flush a marked sequence processor before classifying a late row against its new watermark.
  @Test
  public void testInsertRowFlushesMarkedPartitionBeforeClassification() throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final String devicePath = "root.flush_marked_before_classification";
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, devicePath);
    try {
      for (long time : new long[] {10, 20}) {
        final TSRecord record = new TSRecord(devicePath, time);
        record.addTuple(
            DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(time)));
        dataRegion1.insert(buildInsertRowNodeByTSRecord(record));
        if (time == 10) {
          dataRegion1.syncCloseAllWorkingTsFileProcessors();
        }
      }

      final TsFileProcessor markedSequenceProcessor =
          dataRegion1.getWorkSequenceTsFileProcessors().iterator().next();
      markedSequenceProcessor.getWorkMemTable().setShouldFlush();

      final TSRecord lateRecord = new TSRecord(devicePath, 15);
      lateRecord.addTuple(
          DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(15)));
      final InsertRowNode lateRowNode = buildInsertRowNodeByTSRecord(lateRecord);
      dataRegion1.insert(lateRowNode);

      Assert.assertTrue(dataRegion1.getWorkSequenceTsFileProcessors().isEmpty());
      Assert.assertEquals(1, dataRegion1.getWorkUnsequenceTsFileProcessors().size());
      Assert.assertEquals(
          20L,
          dataRegion1
              .getLastFlushTimeMap()
              .getFlushedTime(
                  TimePartitionUtils.getTimePartitionId(15), lateRowNode.getDeviceID()));
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  // If eviction skips a partition while its DataRegion is writing, the final unlock retries it and
  // releases the manager's retained memory accounting without waiting for another flush.
  @Test
  public void testDeferredFlushTimeMapDegradationRetriesAfterWriteUnlock() throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    final TimePartitionManager timePartitionManager = TimePartitionManager.getInstance();
    final long previousMemoryThreshold =
        IoTDBDescriptor.getInstance()
            .getMemoryConfig()
            .getTimePartitionInfoMemoryManager()
            .getTotalMemorySizeInBytes();
    final long partitionId =
        TimePartitionUtils.getTimePartitionId(
            System.currentTimeMillis() + 10 * TimePartitionUtils.getTimePartitionInterval());
    final IDeviceID flushDevice =
        IDeviceID.Factory.DEFAULT_FACTORY.create("root.deferred_degrade.device");
    final DataRegionId dataRegionId = new DataRegionId(dataRegion.getDataRegionId());
    final CountDownLatch writeLockAcquired = new CountDownLatch(1);
    final CountDownLatch releaseWriteLock = new CountDownLatch(1);
    final Thread lockHolder =
        new Thread(
            () -> {
              dataRegion.writeLock("test-deferred-flush-time-map-degradation");
              writeLockAcquired.countDown();
              try {
                releaseWriteLock.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                dataRegion.writeUnlock();
              }
            });
    try {
      config.setEnableSeparateData(true);
      dataRegion.getLastFlushTimeMap().checkAndCreateFlushedTimePartition(partitionId, true);
      dataRegion
          .getLastFlushTimeMap()
          .updateMultiDeviceFlushedTime(partitionId, Collections.singletonMap(flushDevice, 10L));
      timePartitionManager.setTimePartitionInfoMemoryThreshold(0);
      timePartitionManager.registerTimePartitionInfo(
          new TimePartitionInfo(dataRegionId, partitionId, false, Long.MAX_VALUE, 0, dataRegion));

      lockHolder.start();
      Assert.assertTrue(writeLockAcquired.await(5, TimeUnit.SECONDS));
      timePartitionManager.updateAfterFlushing(dataRegionId, partitionId, 100L, 64L, false);
      Assert.assertFalse(dataRegion.isFlushTimeMapDegraded(partitionId));
      Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(dataRegionId, partitionId));

      releaseWriteLock.countDown();
      lockHolder.join(5000);
      Assert.assertFalse(lockHolder.isAlive());
      Assert.assertTrue(dataRegion.isFlushTimeMapDegraded(partitionId));
      Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, partitionId));
    } finally {
      releaseWriteLock.countDown();
      if (lockHolder.isAlive()) {
        lockHolder.join(5000);
      }
      timePartitionManager.removeTimePartitionInfo(dataRegionId);
      timePartitionManager.setTimePartitionInfoMemoryThreshold(previousMemoryThreshold);
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  @Test
  public void testDeferredFlushTimeMapDegradationRetriesAfterFailedReadLock() throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    final TimePartitionManager timePartitionManager = TimePartitionManager.getInstance();
    final long previousMemoryThreshold =
        IoTDBDescriptor.getInstance()
            .getMemoryConfig()
            .getTimePartitionInfoMemoryManager()
            .getTotalMemorySizeInBytes();
    final long partitionId =
        TimePartitionUtils.getTimePartitionId(
            System.currentTimeMillis() + 11 * TimePartitionUtils.getTimePartitionInterval());
    final IDeviceID flushDevice =
        IDeviceID.Factory.DEFAULT_FACTORY.create("root.failed_read_lock_degrade.device");
    final DataRegionId dataRegionId = new DataRegionId(dataRegion.getDataRegionId());
    final AtomicBoolean readLockAcquired = new AtomicBoolean(true);
    final CountDownLatch readLockAttemptFinished = new CountDownLatch(1);
    boolean tsFileManagerWriteLockAcquired = false;
    final Thread reader =
        new Thread(
            () -> {
              try {
                readLockAcquired.set(dataRegion.tryReadLock(1_000));
                if (readLockAcquired.get()) {
                  dataRegion.readUnlock();
                }
              } finally {
                readLockAttemptFinished.countDown();
              }
            });
    try {
      config.setEnableSeparateData(true);
      dataRegion.getLastFlushTimeMap().checkAndCreateFlushedTimePartition(partitionId, true);
      dataRegion
          .getLastFlushTimeMap()
          .updateMultiDeviceFlushedTime(partitionId, Collections.singletonMap(flushDevice, 10L));
      timePartitionManager.setTimePartitionInfoMemoryThreshold(0);
      timePartitionManager.registerTimePartitionInfo(
          new TimePartitionInfo(dataRegionId, partitionId, false, Long.MAX_VALUE, 64L, dataRegion));

      dataRegion.getTsFileManager().writeLock("test-failed-read-lock-degradation");
      tsFileManagerWriteLockAcquired = true;
      reader.start();
      await()
          .atMost(5, TimeUnit.SECONDS)
          .until(
              () ->
                  Arrays.stream(reader.getStackTrace())
                      .anyMatch(
                          stackTraceElement ->
                              stackTraceElement
                                  .getMethodName()
                                  .equals("tryGetTsFileManagerReadLock")));

      Assert.assertFalse(dataRegion.degradeFlushTimeMap(partitionId));
      Assert.assertFalse(dataRegion.isFlushTimeMapDegraded(partitionId));
      Assert.assertTrue(readLockAttemptFinished.await(5, TimeUnit.SECONDS));
      Assert.assertFalse(readLockAcquired.get());
      Assert.assertTrue(dataRegion.isFlushTimeMapDegraded(partitionId));
      Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, partitionId));
    } finally {
      if (tsFileManagerWriteLockAcquired) {
        dataRegion.getTsFileManager().writeUnlock();
      }
      if (reader.isAlive()) {
        reader.join(5_000);
      }
      timePartitionManager.removeTimePartitionInfo(dataRegionId);
      timePartitionManager.setTimePartitionInfoMemoryThreshold(previousMemoryThreshold);
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  private void assertInsertRowsRetryReclassifiesAfterFlushTimeAdvance(final boolean oneDevice)
      throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final String devicePath =
        oneDevice ? "root.retry_reclassify_one_device" : "root.retry_reclassify";
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, devicePath);
    try {
      final TSRecord existingRecord = new TSRecord(devicePath, 5);
      existingRecord.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(5)));
      dataRegion1.insert(buildInsertRowNodeByTSRecord(existingRecord));
      final TsFileProcessor initialProcessor =
          dataRegion1.getWorkSequenceTsFileProcessors().iterator().next();

      final TsFileProcessor retrySequenceProcessor = Mockito.mock(TsFileProcessor.class);
      final TsFileProcessor retryUnsequenceProcessor = Mockito.mock(TsFileProcessor.class);
      final long timePartitionId = TimePartitionUtils.getTimePartitionId(5);
      Mockito.when(retrySequenceProcessor.getTimeRangeId()).thenReturn(timePartitionId);
      Mockito.when(retryUnsequenceProcessor.getTimeRangeId()).thenReturn(timePartitionId);
      Mockito.when(retrySequenceProcessor.shouldFlush()).thenReturn(false);
      Mockito.when(retryUnsequenceProcessor.shouldFlush()).thenReturn(false);

      final AtomicInteger processorLookupCount = new AtomicInteger();
      final AtomicBoolean retryFlushTimeAdvanced = new AtomicBoolean();
      final AtomicBoolean remainingRowsWereReclassified = new AtomicBoolean();
      dataRegion1.setTsFileProcessorSupplier(
          (partitionId, sequence) -> {
            if (processorLookupCount.getAndIncrement() < 2) {
              return initialProcessor;
            }
            if (retryFlushTimeAdvanced.get()) {
              Assert.assertFalse(sequence);
              remainingRowsWereReclassified.set(true);
            }
            return sequence ? retrySequenceProcessor : retryUnsequenceProcessor;
          });

      final List<Integer> indexList = Arrays.asList(0, 1);
      final List<InsertRowNode> rows = new ArrayList<>();
      for (long time : new long[] {3, 7}) {
        final TSRecord record = new TSRecord(devicePath, time);
        record.addTuple(
            DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(time)));
        rows.add(buildInsertRowNodeByTSRecord(record));
      }

      final org.mockito.stubbing.Answer<Void> advanceRetryFlushTime =
          invocation -> {
            if (retryFlushTimeAdvanced.compareAndSet(false, true)) {
              dataRegion1.flushCallback(
                  (TsFileProcessor) invocation.getMock(),
                  Collections.singletonMap(rows.get(0).getDeviceID(), 7L),
                  System.currentTimeMillis());
            }
            return null;
          };
      Mockito.doAnswer(advanceRetryFlushTime)
          .when(retrySequenceProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));
      Mockito.doAnswer(advanceRetryFlushTime)
          .when(retryUnsequenceProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));

      if (oneDevice) {
        final InsertRowsOfOneDeviceNode insertRowsNode =
            new InsertRowsOfOneDeviceNode(new PlanNodeId(""), indexList, rows);
        insertRowsNode.setTargetPath(new PartialPath(devicePath));
        dataRegion1.insert(insertRowsNode);
        Assert.assertTrue(insertRowsNode.getResults().isEmpty());
      } else {
        final InsertRowsNode insertRowsNode =
            new InsertRowsNode(new PlanNodeId(""), indexList, rows);
        dataRegion1.insert(insertRowsNode);
        Assert.assertTrue(insertRowsNode.getResults().isEmpty());
      }

      Assert.assertTrue(retryFlushTimeAdvanced.get());
      Assert.assertTrue(remainingRowsWereReclassified.get());
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  // A type conflict flushes both processors, so later groups must use the updated partition
  // watermark.
  @Test
  public void testInsertRowsReclassifiesRemainingGroupsAfterTypeConflict() throws Exception {
    assertInsertRowsReclassifiesRemainingGroupsAfterTypeConflict(false);
  }

  // The one-device batch must rebuild groups left after a type-conflict flush advances the
  // watermark.
  @Test
  public void testInsertRowsOfOneDeviceReclassifiesRemainingGroupsAfterTypeConflict()
      throws Exception {
    assertInsertRowsReclassifiesRemainingGroupsAfterTypeConflict(true);
  }

  // Reclassify remaining row groups when an earlier processor advances another partition's
  // watermark.
  @Test
  public void testInsertRowsReclassifiesRemainingGroupsAfterFlushTimeAdvance() throws Exception {
    assertInsertRowsReclassifiesRemainingGroupsAfterFlushTimeAdvance(false);
  }

  // Keep one-device batches safe when a preceding group flushes a later partition.
  @Test
  public void testInsertRowsOfOneDeviceReclassifiesRemainingGroupsAfterFlushTimeAdvance()
      throws Exception {
    assertInsertRowsReclassifiesRemainingGroupsAfterFlushTimeAdvance(true);
  }

  private void assertInsertRowsReclassifiesRemainingGroupsAfterFlushTimeAdvance(
      final boolean oneDevice) throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final String devicePath =
        oneDevice ? "root.reclassify_rows_flush_one_device" : "root.reclassify_rows_flush";
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, devicePath);
    final TsFileProcessor firstPartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor secondPartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final long firstTime = 1L;
    final long secondTime = firstTime + TimePartitionUtils.getTimePartitionInterval();
    final long firstPartitionId = TimePartitionUtils.getTimePartitionId(firstTime);
    final long secondPartitionId = TimePartitionUtils.getTimePartitionId(secondTime);
    final AtomicBoolean aGroupWasReclassifiedAsUnsequence = new AtomicBoolean();
    Mockito.when(firstPartitionProcessor.getTimeRangeId()).thenReturn(firstPartitionId);
    Mockito.when(secondPartitionProcessor.getTimeRangeId()).thenReturn(secondPartitionId);

    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> rows = new ArrayList<>();
    for (long time : new long[] {firstTime, secondTime}) {
      final TSRecord record = new TSRecord(devicePath, time);
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(time)));
      rows.add(buildInsertRowNodeByTSRecord(record));
    }
    final InsertRowsNode sourceNode = new InsertRowsNode(new PlanNodeId(""), indexList, rows);

    dataRegion1.setTsFileProcessorSupplier(
        (timePartitionId, sequence) -> {
          if (!sequence) {
            aGroupWasReclassifiedAsUnsequence.set(true);
          }
          if (timePartitionId == firstPartitionId) {
            return firstPartitionProcessor;
          }
          Assert.assertEquals(secondPartitionId, timePartitionId);
          return secondPartitionProcessor;
        });
    final org.mockito.stubbing.Answer<Void> flushOtherPartition =
        invocation -> {
          final TsFileProcessor flushedProcessor = (TsFileProcessor) invocation.getMock();
          if (flushedProcessor == firstPartitionProcessor) {
            dataRegion1.flushCallback(
                secondPartitionProcessor,
                Collections.singletonMap(rows.get(1).getDeviceID(), secondTime),
                System.currentTimeMillis());
          } else {
            dataRegion1.flushCallback(
                firstPartitionProcessor,
                Collections.singletonMap(rows.get(0).getDeviceID(), firstTime),
                System.currentTimeMillis());
          }
          return null;
        };
    Mockito.doAnswer(flushOtherPartition)
        .when(firstPartitionProcessor)
        .insertRows(any(InsertRowsNode.class), any(long[].class));
    Mockito.doAnswer(flushOtherPartition)
        .when(secondPartitionProcessor)
        .insertRows(any(InsertRowsNode.class), any(long[].class));

    try {
      if (oneDevice) {
        final InsertRowsOfOneDeviceNode insertRowsNode =
            new InsertRowsOfOneDeviceNode(new PlanNodeId(""), indexList, rows);
        insertRowsNode.setTargetPath(new PartialPath(devicePath));
        dataRegion1.insert(insertRowsNode);
        Assert.assertTrue(insertRowsNode.getResults().isEmpty());
      } else {
        dataRegion1.insert(sourceNode);
        Assert.assertTrue(sourceNode.getResults().isEmpty());
      }

      Assert.assertTrue(aGroupWasReclassifiedAsUnsequence.get());
      Mockito.verify(firstPartitionProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));
      Mockito.verify(secondPartitionProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  private void assertInsertRowsReclassifiesRemainingGroupsAfterTypeConflict(final boolean oneDevice)
      throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final String devicePath =
        oneDevice ? "root.reclassify_rows_one_device" : "root.reclassify_rows";
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, devicePath);
    try {
      final TSRecord initialRecord = new TSRecord(devicePath, 5);
      initialRecord.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(5)));
      dataRegion1.insert(buildInsertRowNodeByTSRecord(initialRecord));
      dataRegion1.syncCloseAllWorkingTsFileProcessors();

      for (long time : new long[] {7, 4}) {
        final TSRecord record = new TSRecord(devicePath, time);
        record.addTuple(
            DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(time)));
        dataRegion1.insert(buildInsertRowNodeByTSRecord(record));
      }
      Assert.assertEquals(1, dataRegion1.getWorkSequenceTsFileProcessors().size());
      Assert.assertEquals(1, dataRegion1.getWorkUnsequenceTsFileProcessors().size());

      final List<Integer> indexList = Arrays.asList(0, 1);
      final List<InsertRowNode> rows = new ArrayList<>();
      for (long time : new long[] {4, 6}) {
        final TSRecord record = new TSRecord(devicePath, time);
        record.addTuple(
            DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(time)));
        rows.add(buildInsertRowNodeByTSRecord(record));
      }

      if (oneDevice) {
        final InsertRowsOfOneDeviceNode insertRowsNode =
            new InsertRowsOfOneDeviceNode(new PlanNodeId(""), indexList, rows);
        insertRowsNode.setTargetPath(new PartialPath(devicePath));
        dataRegion1.insert(insertRowsNode);
        Assert.assertTrue(insertRowsNode.getResults().isEmpty());
      } else {
        final InsertRowsNode insertRowsNode =
            new InsertRowsNode(new PlanNodeId(""), indexList, rows);
        dataRegion1.insert(insertRowsNode);
        Assert.assertTrue(insertRowsNode.getResults().isEmpty());
      }
      Assert.assertEquals(
          7L,
          dataRegion1
              .getLastFlushTimeMap()
              .getFlushedTime(TimePartitionUtils.getTimePartitionId(4), rows.get(0).getDeviceID()));
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  private void assertInsertRowsTypeRetryKeepsSuccessfulFragments(final boolean oneDevice)
      throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final String devicePath = oneDevice ? "root.retry_rows_one_device" : "root.retry_rows";
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, devicePath);
    try {
      final TSRecord existingRecord = new TSRecord(devicePath, 5);
      existingRecord.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(5)));
      dataRegion1.insert(buildInsertRowNodeByTSRecord(existingRecord));
      final TsFileProcessor initialProcessor =
          dataRegion1.getWorkSequenceTsFileProcessors().iterator().next();

      final TsFileProcessor successfulRetryProcessor = Mockito.mock(TsFileProcessor.class);
      final TsFileProcessor failedRetryProcessor = Mockito.mock(TsFileProcessor.class);
      Mockito.when(successfulRetryProcessor.shouldFlush()).thenReturn(false);
      Mockito.doThrow(new WriteProcessException("mock retry fragment failure"))
          .when(failedRetryProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));

      final AtomicInteger processorLookupCount = new AtomicInteger();
      dataRegion1.setTsFileProcessorSupplier(
          (timePartitionId, sequence) -> {
            if (processorLookupCount.getAndIncrement() < 2) {
              return initialProcessor;
            }
            return sequence ? failedRetryProcessor : successfulRetryProcessor;
          });

      final List<Integer> indexList = Arrays.asList(0, 1);
      final List<InsertRowNode> rows = new ArrayList<>();
      for (long time : new long[] {3, 7}) {
        final TSRecord record = new TSRecord(devicePath, time);
        record.addTuple(
            DataPoint.getDataPoint(TSDataType.INT64, measurementId, String.valueOf(time)));
        rows.add(buildInsertRowNodeByTSRecord(record));
      }

      if (oneDevice) {
        final InsertRowsOfOneDeviceNode insertRowsNode =
            new InsertRowsOfOneDeviceNode(new PlanNodeId(""), indexList, rows);
        insertRowsNode.setTargetPath(new PartialPath(devicePath));
        try {
          dataRegion1.insert(insertRowsNode);
          Assert.fail("Expected BatchProcessException");
        } catch (BatchProcessException e) {
          assertOnlySecondRetryFragmentFailed(insertRowsNode.getResults());
        }
      } else {
        final InsertRowsNode insertRowsNode =
            new InsertRowsNode(new PlanNodeId(""), indexList, rows);
        try {
          dataRegion1.insert(insertRowsNode);
          Assert.fail("Expected BatchProcessException");
        } catch (BatchProcessException e) {
          assertOnlySecondRetryFragmentFailed(insertRowsNode.getResults());
        }
      }

      Mockito.verify(successfulRetryProcessor)
          .insertRows(any(InsertRowsNode.class), any(long[].class));
      Mockito.verify(failedRetryProcessor).insertRows(any(InsertRowsNode.class), any(long[].class));
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  private void assertOnlySecondRetryFragmentFailed(final Map<Integer, TSStatus> results) {
    Assert.assertEquals(1, results.size());
    Assert.assertFalse(results.containsKey(0));
    Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), results.get(1).getCode());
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
    TreeDeviceSchemaCacheManager.getInstance()
        .declareLastCache(dataRegion1.getDatabaseName(), lastCachePath);

    final List<Integer> indexList = Arrays.asList(0, 1);
    final List<InsertRowNode> nodes = new ArrayList<>();
    final long[] times = new long[] {1, failingTime};
    final int[] values = new int[] {10, 20};
    for (int i = 0; i < times.length; i++) {
      final long time = times[i];
      final TSRecord record = new TSRecord("root.cache_rows", time);
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(values[i])));
      nodes.add(buildInsertRowNodeByTSRecord(record));
    }
    final InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""), indexList, nodes);

    try {
      dataRegion1.insert(insertRowsNode);
      Assert.fail("Expected BatchProcessException");
    } catch (BatchProcessException e) {
      final TimeValuePair lastCache =
          TreeDeviceSchemaCacheManager.getInstance().getLastCache(lastCachePath);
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
              TSStatus[] results = invocation.getArgument(2);
              results[0] = RpcUtils.SUCCESS_STATUS;
              results[1] =
                  RpcUtils.getStatus(
                      TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode(), "mock row failure");
              throw new WriteProcessException("mock tablet failure");
            })
        .when(processor)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));
    Mockito.when(processor.shouldFlush()).thenReturn(false);
    Mockito.when(processor.isSequence()).thenReturn(true);
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);

    final MeasurementPath lastCachePath =
        new MeasurementPath(
            "root.cache_tablet",
            measurementId,
            new MeasurementSchema(
                measurementId, TSDataType.INT32, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
    TreeDeviceSchemaCacheManager.getInstance()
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
      final TimeValuePair lastCache =
          TreeDeviceSchemaCacheManager.getInstance().getLastCache(lastCachePath);
      Assert.assertNotNull(lastCache);
      Assert.assertEquals(1, lastCache.getTimestamp());
      Assert.assertEquals(10, lastCache.getValue().getInt());
    } finally {
      dataRegion1.syncDeleteDataFiles();
      COMMON_CONFIG.setLastCacheEnable(originalLastCacheEnable);
    }
  }

  @Test
  public void testInsertTabletRejectMarksAllRowsFailed() throws Exception {
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.reject_tablet");
    final TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
    Mockito.doThrow(new WriteProcessRejectException("mock tablet rejection"))
        .when(processor)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));
    dataRegion1.setTsFileProcessorSupplier((timePartitionId, sequence) -> processor);

    final InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.reject_tablet"),
            false,
            new String[] {measurementId},
            new TSDataType[] {TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema(measurementId, TSDataType.INT64, TSEncoding.PLAIN)
            },
            new long[] {1L, 2L},
            null,
            new Object[] {new long[] {1L, 2L}},
            2);

    try {
      dataRegion1.insertTablet(insertTabletNode);
      Assert.fail("Expected BatchProcessException");
    } catch (final BatchProcessException e) {
      for (final TSStatus status : e.getFailingStatus()) {
        Assert.assertEquals(TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode(), status.getCode());
      }
    } finally {
      dataRegion1.syncDeleteDataFiles();
    }
  }

  // A flush in the first Tablet partition must reclassify later rows before their processor is
  // chosen.
  @Test
  public void testInsertTabletReclassifiesRemainingPartitionsAfterFlush() throws Exception {
    assertInsertTabletReclassifiesRemainingPartitionsAfterFlush(true);
  }

  // A watermark map change without a flush callback must not trigger Tablet reclassification.
  @Test
  public void testInsertTabletKeepsInitialClassificationWithoutFlushCallback() throws Exception {
    assertInsertTabletReclassifiesRemainingPartitionsAfterFlush(false);
  }

  // Adjacent devices share a sequence range but have different watermarks. Keep the original
  // unsequence prefix and move all rows equal to either new watermark, including duplicates.
  @Test
  public void testInsertTabletReclassifiesMergedRangesPerDevice() throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final HookedDataRegion region =
        new HookedDataRegion(systemDir, "root.reclassify_tablet_devices");
    final long t = TimePartitionUtils.getTimePartitionInterval();
    final long partitionId = TimePartitionUtils.getTimePartitionId(t + 1);
    final IDeviceID firstDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.tablet.d1");
    final IDeviceID secondDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.tablet.d2");
    final TsFileProcessor firstPartition = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor sequenceProcessor = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor unsequenceProcessor = Mockito.mock(TsFileProcessor.class);
    Mockito.when(sequenceProcessor.getTimeRangeId()).thenReturn(partitionId);
    region.setTsFileProcessorSupplier(
        (id, sequence) -> {
          if (id == partitionId) {
            return sequence ? sequenceProcessor : unsequenceProcessor;
          }
          Assert.assertTrue(sequence);
          return firstPartition;
        });

    final long[] times = {1, t + 1, t + 2, t + 2, t + 3, t + 1, t + 2, t + 3, t + 4};
    final InsertTabletNode tablet =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.reclassify_tablet_devices"),
            false,
            new String[] {measurementId},
            new TSDataType[] {TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema(measurementId, TSDataType.INT64, TSEncoding.PLAIN)
            },
            times,
            null,
            new Object[] {times.clone()},
            times.length) {
          @Override
          public IDeviceID getDeviceID(final int rowIdx) {
            return rowIdx < 5 ? firstDevice : secondDevice;
          }

          @Override
          public List<Pair<IDeviceID, Integer>> splitByDevice(final int start, final int end) {
            return Arrays.asList(new Pair<>(firstDevice, 5), new Pair<>(secondDevice, end));
          }
        };

    Mockito.doAnswer(
            invocation -> {
              region.flushCallback(
                  sequenceProcessor,
                  Map.of(firstDevice, t + 2, secondDevice, t + 3),
                  System.currentTimeMillis());
              return null;
            })
        .when(firstPartition)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));

    try {
      region
          .getLastFlushTimeMap()
          .updateMultiDeviceFlushedTime(partitionId, Map.of(firstDevice, t + 1));
      region.insertTablet(tablet);
      verifyTabletRanges(sequenceProcessor, new int[] {4, 5}, new int[] {8, 9});
      verifyTabletRanges(unsequenceProcessor, new int[] {1, 4}, new int[] {5, 8});
    } finally {
      region.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  private static void verifyTabletRanges(TsFileProcessor processor, int[]... expected)
      throws Exception {
    @SuppressWarnings("unchecked")
    final ArgumentCaptor<List<int[]>> ranges = ArgumentCaptor.forClass(List.class);
    Mockito.verify(processor)
        .insertTablet(
            any(InsertTabletNode.class),
            ranges.capture(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));
    Assert.assertArrayEquals(expected, ranges.getValue().toArray(new int[0][]));
  }

  private void assertInsertTabletReclassifiesRemainingPartitionsAfterFlush(
      final boolean notifyFlushCallback) throws Exception {
    final boolean originalEnableSeparateData = config.isEnableSeparateData();
    config.setEnableSeparateData(true);
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.reclassify_tablet");
    final TsFileProcessor firstPartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor secondPartitionProcessor = Mockito.mock(TsFileProcessor.class);
    final long firstTime = 1L;
    final long secondTime = firstTime + TimePartitionUtils.getTimePartitionInterval();
    final long firstPartitionId = TimePartitionUtils.getTimePartitionId(firstTime);
    final long secondPartitionId = TimePartitionUtils.getTimePartitionId(secondTime);
    final AtomicBoolean secondPartitionWasUnsequence = new AtomicBoolean();
    Mockito.when(secondPartitionProcessor.getTimeRangeId()).thenReturn(secondPartitionId);

    final InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.reclassify_tablet"),
            false,
            new String[] {measurementId},
            new TSDataType[] {TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema(measurementId, TSDataType.INT64, TSEncoding.PLAIN)
            },
            new long[] {firstTime, secondTime},
            null,
            new Object[] {new long[] {firstTime, secondTime}},
            2);

    dataRegion1.setTsFileProcessorSupplier(
        (timePartitionId, sequence) -> {
          if (timePartitionId == firstPartitionId) {
            Assert.assertTrue(sequence);
            return firstPartitionProcessor;
          }
          Assert.assertEquals(secondPartitionId, timePartitionId);
          secondPartitionWasUnsequence.set(!sequence);
          return secondPartitionProcessor;
        });
    Mockito.doAnswer(
            invocation -> {
              final Map<IDeviceID, Long> flushedTimes =
                  Collections.singletonMap(insertTabletNode.getDeviceID(1), secondTime);
              if (notifyFlushCallback) {
                dataRegion1.flushCallback(
                    secondPartitionProcessor, flushedTimes, System.currentTimeMillis());
              } else {
                dataRegion1
                    .getLastFlushTimeMap()
                    .updateMultiDeviceFlushedTime(secondPartitionId, flushedTimes);
              }
              return null;
            })
        .when(firstPartitionProcessor)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));

    try {
      dataRegion1.insertTablet(insertTabletNode);

      Assert.assertEquals(notifyFlushCallback, secondPartitionWasUnsequence.get());
      Mockito.verify(firstPartitionProcessor)
          .insertTablet(
              any(InsertTabletNode.class),
              anyList(),
              any(TSStatus[].class),
              anyBoolean(),
              any(long[].class));
      Mockito.verify(secondPartitionProcessor)
          .insertTablet(
              any(InsertTabletNode.class),
              anyList(),
              any(TSStatus[].class),
              anyBoolean(),
              any(long[].class));
    } finally {
      dataRegion1.syncDeleteDataFiles();
      config.setEnableSeparateData(originalEnableSeparateData);
    }
  }

  @Test
  public void testInsertTabletTypeRetryDoesNotReplaySuccessfulFragments() throws Exception {
    final HookedDataRegion dataRegion1 = new HookedDataRegion(systemDir, "root.retry_tablet");
    final TsFileProcessor firstProcessor = Mockito.mock(TsFileProcessor.class);
    final TsFileProcessor secondProcessor = Mockito.mock(TsFileProcessor.class);
    final AtomicInteger insertionCount = new AtomicInteger();
    final org.mockito.stubbing.Answer<Void> insertionAnswer =
        invocation -> {
          if (insertionCount.incrementAndGet() == 2) {
            throw new DataTypeInconsistentException(TSDataType.INT32, TSDataType.INT64);
          }
          return null;
        };
    Mockito.doAnswer(insertionAnswer)
        .when(firstProcessor)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));
    Mockito.doAnswer(insertionAnswer)
        .when(secondProcessor)
        .insertTablet(
            any(InsertTabletNode.class),
            anyList(),
            any(TSStatus[].class),
            anyBoolean(),
            any(long[].class));

    final long firstTime = 1L;
    final long secondTime = firstTime + TimePartitionUtils.getTimePartitionInterval();
    final long firstPartitionId = TimePartitionUtils.getTimePartitionId(firstTime);
    Assert.assertNotEquals(firstPartitionId, TimePartitionUtils.getTimePartitionId(secondTime));
    dataRegion1.setTsFileProcessorSupplier(
        (timePartitionId, sequence) ->
            timePartitionId == firstPartitionId ? firstProcessor : secondProcessor);

    final InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new QueryId("test_write").genPlanNodeId(),
            new PartialPath("root.retry_tablet"),
            false,
            new String[] {measurementId},
            new TSDataType[] {TSDataType.INT64},
            new MeasurementSchema[] {
              new MeasurementSchema(measurementId, TSDataType.INT64, TSEncoding.PLAIN)
            },
            new long[] {firstTime, secondTime},
            null,
            new Object[] {new long[] {1L, 2L}},
            2);
    try {
      dataRegion1.insertTablet(insertTabletNode);
      Assert.assertEquals(3, insertionCount.get());
    } finally {
      dataRegion1.syncDeleteDataFiles();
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
      TSRecord record = new TSRecord("root.ln22", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion1.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion1.syncCloseAllWorkingTsFileProcessors();
    }
    dataRegion1.syncCloseAllWorkingTsFileProcessors();
    IDeviceID tmpDeviceId = IDeviceID.Factory.DEFAULT_FACTORY.create("root.ln22");
    QueryDataSource queryDataSource =
        dataRegion1.query(
            Collections.singletonList(
                new NonAlignedFullPath(
                    tmpDeviceId, new MeasurementSchema(measurementId, TSDataType.INT32))),
            tmpDeviceId,
            context,
            null,
            null);
    Assert.assertEquals(10, queryDataSource.getSeqResources().size());
    Assert.assertEquals(0, queryDataSource.getUnseqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      assertTrue(resource.isClosed());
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
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 10; j >= 1; j--) {
      TSRecord record = new TSRecord(deviceId, j);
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
            Collections.singletonList(nonAlignedFullPath), device, context, null, null);
    Assert.assertEquals(2, queryDataSource.getSeqResources().size());
    for (TsFileResource resource : queryDataSource.getSeqResources()) {
      assertTrue(resource.isClosed());
    }
    for (TsFileResource resource : queryDataSource.getUnseqResources()) {
      assertTrue(resource.isClosed());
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
  public void testDeleteStorageGroupWhenCompacting() throws Exception {
    IoTDBDescriptor.getInstance().getConfig().setInnerCompactionCandidateFileNum(10);
    try {
      for (int j = 0; j < 10; j++) {
        TSRecord record = new TSRecord(deviceId, j);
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
              CompactionTaskSerialID.ZERO);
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
      assertTrue(dataRegion.getTsFileManager().isAllowCompaction());
    } finally {
      new CompactionConfigRestorer().restoreCompactionConfig();
    }
  }

  @Test
  public void testTimedFlushSeqMemTable()
      throws IllegalPathException, InterruptedException, WriteProcessException, ShutdownException {
    // create one sequence memtable
    TSRecord record = new TSRecord(deviceId, 10000);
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
    TSRecord record = new TSRecord(deviceId, 10000);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    Assert.assertEquals(1, MemTableManager.getInstance().getCurrentMemtableNumber());
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertEquals(0, MemTableManager.getInstance().getCurrentMemtableNumber());

    // create one unsequence memtable
    record = new TSRecord(deviceId, 1);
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
            TSRecord record = new TSRecord("root.vehicle.d" + d, count);
            record.addTuple(
                DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(count)));
            dataRegion.insert(buildInsertRowNodeByTSRecord(record));
          }
        }
      } else {
        for (int d = 0; d < 3; d++) {
          for (int count = i * 100; count < i * 100 + 100; count++) {
            TSRecord record = new TSRecord("root.vehicle.d" + d, count);
            record.addTuple(
                DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(count)));
            dataRegion.insert(buildInsertRowNodeByTSRecord(record));
          }
        }
      }
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    }

    MeasurementPath path = new MeasurementPath("root.vehicle.d2.s0");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 150);
    deleteDataNode1.setSearchIndex(0);
    // delete root.vehicle.d2.s0 data in the second file
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d2.s0"), deleteDataNode1);

    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path), 150, 450);
    deleteDataNode2.setSearchIndex(0);
    // delete root.vehicle.d2.s0 data in the third file
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d2.s0"), deleteDataNode2);

    for (int i = 0; i < dataRegion.getSequenceFileList().size(); i++) {
      TsFileResource resource = dataRegion.getSequenceFileList().get(i);
      if (i == 1) {
        assertTrue(resource.anyModFileExists());
        Assert.assertEquals(2, resource.getAllModEntries().size());
      } else if (i == 3) {
        assertTrue(resource.anyModFileExists());
        Assert.assertEquals(1, resource.getAllModEntries().size());
      } else {
        Assert.assertFalse(resource.anyModFileExists());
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
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    MeasurementPath path = new MeasurementPath("root.vehicle.d2.s0");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 70);
    deleteDataNode1.setSearchIndex(0);
    // delete data which is in memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d2.s0"), deleteDataNode1);

    MeasurementPath path2 = new MeasurementPath("root.vehicle.d200.s0");
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path2), 50, 70);
    deleteDataNode2.setSearchIndex(0);
    // delete data which is not in memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d200.s0"), deleteDataNode2);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.anyModFileExists());
  }

  @Test
  public void testDeleteDataInSeqFlushingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    MeasurementPath path = new MeasurementPath("root.vehicle.d0.s0");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 99);
    deleteDataNode1.setSearchIndex(0);
    MeasurementPath path2 = new MeasurementPath("root.vehicle.d200.s0");
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path2), 50, 70);
    deleteDataNode2.setSearchIndex(0);
    // delete data which is not in flushing memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode1);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode2);

    DeleteDataNode deleteDataNode3 =
        new DeleteDataNode(new PlanNodeId("3"), Collections.singletonList(path), 50, 100);
    deleteDataNode3.setSearchIndex(0);
    DeleteDataNode deleteDataNode4 =
        new DeleteDataNode(new PlanNodeId("4"), Collections.singletonList(path), 50, 150);
    deleteDataNode4.setSearchIndex(0);
    DeleteDataNode deleteDataNode5 =
        new DeleteDataNode(new PlanNodeId("5"), Collections.singletonList(path), 100, 190);
    deleteDataNode5.setSearchIndex(0);
    // delete data which is in flushing memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode3);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode4);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode4);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    assertTrue(tsFileResource.anyModFileExists());
    Assert.assertEquals(3, tsFileResource.getAllModEntries().size());
  }

  @Test
  public void testDeleteDataInUnSeqFlushingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    MeasurementPath path = new MeasurementPath("root.vehicle.d0.s0");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 99);
    deleteDataNode1.setSearchIndex(0);
    MeasurementPath path2 = new MeasurementPath("root.vehicle.d200.s0");
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path2), 50, 70);
    deleteDataNode2.setSearchIndex(0);
    // delete data which is not in work memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode1);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode2);

    DeleteDataNode deleteDataNode3 =
        new DeleteDataNode(new PlanNodeId("3"), Collections.singletonList(path), 50, 100);
    deleteDataNode3.setSearchIndex(0);
    DeleteDataNode deleteDataNode4 =
        new DeleteDataNode(new PlanNodeId("4"), Collections.singletonList(path), 50, 150);
    deleteDataNode4.setSearchIndex(0);
    DeleteDataNode deleteDataNode5 =
        new DeleteDataNode(new PlanNodeId("5"), Collections.singletonList(path), 100, 190);
    deleteDataNode5.setSearchIndex(0);
    // delete data which is in work memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode3);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode4);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode5);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.anyModFileExists());

    // insert unseq data points
    for (int j = 50; j < 100; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    DeleteDataNode deleteDataNode6 =
        new DeleteDataNode(new PlanNodeId("6"), Collections.singletonList(path), 200, 299);
    deleteDataNode6.setSearchIndex(0);
    // delete data which is not in work memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode6);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d200.s0"), deleteDataNode2);

    DeleteDataNode deleteDataNode7 =
        new DeleteDataNode(new PlanNodeId("7"), Collections.singletonList(path), 80, 85);
    deleteDataNode7.setSearchIndex(0);
    // delete data which is in work memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode7);

    Assert.assertFalse(tsFileResource.anyModFileExists());

    tsFileResource = dataRegion.getTsFileManager().getTsFileList(false).get(0);
    TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
    tsFileProcessor.getFlushingMemTable().addLast(tsFileProcessor.getWorkMemTable());

    DeleteDataNode deleteDataNode8 =
        new DeleteDataNode(new PlanNodeId("8"), Collections.singletonList(path), 0, 49);
    deleteDataNode8.setSearchIndex(0);
    DeleteDataNode deleteDataNode9 =
        new DeleteDataNode(new PlanNodeId("9"), Collections.singletonList(path), 100, 200);
    deleteDataNode9.setSearchIndex(0);
    // delete data which is not in flushing memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode8);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode9);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d200.s0"), deleteDataNode2);

    DeleteDataNode deleteDataNode10 =
        new DeleteDataNode(new PlanNodeId("10"), Collections.singletonList(path2), 25, 50);
    deleteDataNode10.setSearchIndex(0);
    DeleteDataNode deleteDataNode11 =
        new DeleteDataNode(new PlanNodeId("11"), Collections.singletonList(path2), 50, 80);
    deleteDataNode11.setSearchIndex(0);
    DeleteDataNode deleteDataNode12 =
        new DeleteDataNode(new PlanNodeId("12"), Collections.singletonList(path2), 99, 150);
    deleteDataNode12.setSearchIndex(0);
    // delete data which is in flushing memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode10);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode11);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode12);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    assertTrue(tsFileResource.anyModFileExists());
    Assert.assertEquals(3, tsFileResource.getAllModEntries().size());
  }

  @Test
  public void testDeleteDataInSeqWorkingMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord("root.vehicle.d0", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord("root.vehicle.d199", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    MeasurementPath path = new MeasurementPath("root.vehicle.d0.s0");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 99);
    deleteDataNode1.setSearchIndex(0);
    MeasurementPath path2 = new MeasurementPath("root.vehicle.d200.s0");
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path2), 50, 70);
    deleteDataNode2.setSearchIndex(0);
    // delete data which is not in working memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode1);
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d200.s0"), deleteDataNode2);

    MeasurementPath path3 = new MeasurementPath("root.vehicle.d199.*");
    DeleteDataNode deleteDataNode3 =
        new DeleteDataNode(new PlanNodeId("3"), Collections.singletonList(path3), 50, 500);
    deleteDataNode3.setSearchIndex(0);
    // delete data which is in working memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d199.*"), deleteDataNode3);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.anyModFileExists());
    Assert.assertFalse(
        tsFileResource
            .getDevices()
            .contains(IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d199")));
  }

  @Test
  public void testFlushingEmptyMemtable()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);

    MeasurementPath path = new MeasurementPath("root.vehicle.d0.s0");
    DeleteDataNode deleteDataNode =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 100, 200);
    deleteDataNode.setSearchIndex(0);
    // delete all data which is in flushing memtable
    dataRegion.deleteByDevice(new MeasurementPath("root.vehicle.d0.s0"), deleteDataNode);

    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertFalse(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.anyModFileExists());
    Assert.assertFalse(dataRegion.getTsFileManager().contains(tsFileResource, true));
    Assert.assertFalse(
        dataRegion.getWorkSequenceTsFileProcessors().contains(tsFileResource.getProcessor()));
  }

  @Test
  public void testDeletedRegionStopsItsLoadManagerAndRefusesANewOne() throws Exception {
    final LoadTsFileManager manager = dataRegion.getLoadTsFileManager();
    Assert.assertFalse(manager.isStopped());

    StorageEngine.getInstance().deleteDataRegion(new DataRegionId(0));

    Assert.assertTrue(manager.isStopped());
    // The region keeps the one manager it published, stopped.
    Assert.assertSame(manager, dataRegion.getLoadTsFileManagerIfPresent().orElse(null));
    try {
      dataRegion.getLoadTsFileManager();
      Assert.fail("A deleted region has to refuse to publish a LOAD manager");
    } catch (final IllegalStateException e) {
      Assert.assertTrue(e.getMessage().contains("is deleted"));
    }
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
      TSRecord record = new TSRecord(deviceId, timestamp);
      record.addTuple(
          DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(timestamp)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final MeasurementPath path = new MeasurementPath("root.vehicle.d0.**");
    final DeleteDataNode deleteDataNode =
        new DeleteDataNode(
            new PlanNodeId("historical-extraction"), Collections.singletonList(path), 100, 109);
    deleteDataNode.setSearchIndex(0);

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
                  dataRegion.deleteDataDirectly(path, deleteDataNode);
                } catch (final IOException | WriteProcessRejectException e) {
                  throw new RuntimeException(e);
                }
                return null;
              });
      deletion.get(1, TimeUnit.MINUTES);
    } finally {
      dataRegion.getTsFileManager().unlockForHistoricalTsFileExtraction();
      executor.shutdown();
      Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    assertTrue(resource.getTsFile().exists());
    assertTrue(resource.anyModFileExists());
  }

  @Test
  public void testDeleteDataDirectlySeqWriteModsOrDeleteFiles()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    TsFileResource tsFileResource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    // delete data in work mem, no mods.
    MeasurementPath path = new MeasurementPath("root.vehicle.d0.**");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 50, 100);
    deleteDataNode1.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode1);
    assertTrue(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.anyModFileExists());

    dataRegion.syncCloseAllWorkingTsFileProcessors();

    // delete data in closed file, but time not match
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path), 100, 120);
    deleteDataNode2.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode2);
    assertTrue(tsFileResource.getTsFile().exists());
    assertTrue(tsFileResource.anyModFileExists());

    // delete data in closed file, and time all match
    DeleteDataNode deleteDataNode3 =
        new DeleteDataNode(new PlanNodeId("3"), Collections.singletonList(path), 100, 199);
    deleteDataNode3.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode3);
    Assert.assertFalse(tsFileResource.getTsFile().exists());
    Assert.assertFalse(tsFileResource.anyModFileExists());
  }

  @Test
  public void testDeleteDataDirectlyUnseqWriteModsOrDeleteFiles()
      throws IllegalPathException, WriteProcessException, IOException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResourceSeq = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    for (int j = 30; j < 100; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }

    dataRegion.syncCloseWorkingTsFileProcessors(true);
    TsFileResource tsFileResourceUnSeq = dataRegion.getTsFileManager().getTsFileList(false).get(0);

    assertTrue(tsFileResourceSeq.getTsFile().exists());
    assertTrue(tsFileResourceUnSeq.getTsFile().exists());

    // already closed, will have a mods file.
    MeasurementPath path = new MeasurementPath("root.vehicle.d0.**");
    DeleteDataNode deleteDataNode1 =
        new DeleteDataNode(new PlanNodeId("1"), Collections.singletonList(path), 40, 60);
    deleteDataNode1.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode1);
    // not close yet, just delete in memory.
    DeleteDataNode deleteDataNode2 =
        new DeleteDataNode(new PlanNodeId("2"), Collections.singletonList(path), 140, 160);
    deleteDataNode2.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode2);

    // delete data in mem table, there is no mods
    assertTrue(tsFileResourceSeq.getTsFile().exists());
    assertTrue(tsFileResourceUnSeq.getTsFile().exists());
    assertTrue(tsFileResourceSeq.anyModFileExists());
    Assert.assertFalse(tsFileResourceUnSeq.anyModFileExists());
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    DeleteDataNode deleteDataNode3 =
        new DeleteDataNode(new PlanNodeId("3"), Collections.singletonList(path), 40, 80);
    deleteDataNode3.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode3);
    assertTrue(tsFileResourceUnSeq.getTsFile().exists());
    assertTrue(tsFileResourceUnSeq.anyModFileExists());

    // seq file and unseq file have data file and mod file now,
    // this deletion will remove data file and mod file.
    DeleteDataNode deleteDataNode4 =
        new DeleteDataNode(new PlanNodeId("4"), Collections.singletonList(path), 30, 100);
    deleteDataNode4.setSearchIndex(0);
    DeleteDataNode deleteDataNode5 =
        new DeleteDataNode(new PlanNodeId("5"), Collections.singletonList(path), 100, 199);
    deleteDataNode5.setSearchIndex(0);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode4);
    dataRegion.deleteDataDirectly(new MeasurementPath("root.vehicle.d0.**"), deleteDataNode5);

    Assert.assertFalse(tsFileResourceSeq.getTsFile().exists());
    Assert.assertFalse(tsFileResourceUnSeq.getTsFile().exists());
    Assert.assertFalse(tsFileResourceSeq.anyModFileExists());
    Assert.assertFalse(tsFileResourceUnSeq.anyModFileExists());
  }

  @Test
  public void testTableDeletionFallsBackToModsForCompactingFile() throws Exception {
    RelationalInsertTabletNode insertTabletNode = genInsertTabletNode(10, 0);
    dataRegion.insertTablet(insertTabletNode);
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    TsFileResource sourceTsFile = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    assertTrue(sourceTsFile.transformStatus(TsFileResourceStatus.COMPACTION_CANDIDATE));
    assertTrue(sourceTsFile.transformStatus(TsFileResourceStatus.COMPACTING));

    TsFileResource targetTsFile =
        new TsFileResource(new File(sourceTsFile.getTsFile().getParent(), "target.tsfile"));
    CompactionUtils.prepareCompactionModFiles(
        Collections.singletonList(targetTsFile), Collections.singletonList(sourceTsFile));
    Assert.assertFalse(targetTsFile.anyModFileExists());

    TableDeletionEntry deletionEntry =
        new TableDeletionEntry(
            new DeletionPredicate(StatementTestUtils.tableName(), new NOP()),
            new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE));
    dataRegion.deleteByTable(
        new RelationalDeleteDataNode(
            SchemaDeletionModProgress.dropTablePlanNodeId(42),
            deletionEntry,
            dataRegion.getDatabaseName()));

    Assert.assertEquals(
        new TDropTableModProgress(1).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(42));

    assertTrue(sourceTsFile.getTsFile().exists());
    assertTrue(sourceTsFile.isCompacting());
    assertTrue(sourceTsFile.anyModFileExists());
    assertTrue(targetTsFile.anyModFileExists());
    try {
      targetTsFile.getModFileForWrite().close();
      Assert.assertEquals(
          Collections.singletonList(deletionEntry),
          ModificationFile.readAllModifications(targetTsFile.getTsFile(), false));
    } finally {
      targetTsFile.removeModFile();
    }
  }

  @Test
  public void testTreeDeletionCascadesModsForAlreadyDeletedCompactionSource() throws Exception {
    final TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final TsFileResource sourceTsFile = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final TsFileResource targetTsFile =
        new TsFileResource(new File(sourceTsFile.getTsFile().getParent(), "tree-target.tsfile"));
    try {
      sourceTsFile.link(targetTsFile);
      sourceTsFile.setStatusForTest(TsFileResourceStatus.DELETED);

      final MeasurementPath deletionPath = new MeasurementPath(deviceId, measurementId);
      final TreeDeletionEntry deletionEntry =
          new TreeDeletionEntry(deletionPath, Long.MIN_VALUE, Long.MAX_VALUE);
      dataRegion.deleteByDevice(
          deletionPath,
          new DeleteDataNode(
              new PlanNodeId("tree-deletion"),
              Collections.singletonList(deletionPath),
              Long.MIN_VALUE,
              Long.MAX_VALUE));

      targetTsFile.getModFileForWrite().close();
      assertTrue(sourceTsFile.getTsFile().exists());
      assertTrue(targetTsFile.getTsFile().exists());
      Assert.assertEquals(
          Collections.singletonList(deletionEntry),
          ModificationFile.readAllModifications(targetTsFile.getTsFile(), false));
    } finally {
      Assert.assertTrue(targetTsFile.remove());
    }
  }

  @Test
  public void testTableDeletionCascadesModsForAlreadyDeletedCompactionSource() throws Exception {
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final TsFileResource sourceTsFile = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final TsFileResource targetTsFile =
        new TsFileResource(new File(sourceTsFile.getTsFile().getParent(), "table-target.tsfile"));
    try {
      sourceTsFile.link(targetTsFile);
      sourceTsFile.setStatusForTest(TsFileResourceStatus.DELETED);

      final TableDeletionEntry deletionEntry =
          new TableDeletionEntry(
              new DeletionPredicate(StatementTestUtils.tableName(), new NOP()),
              new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE));
      dataRegion.deleteByTable(
          new RelationalDeleteDataNode(
              SchemaDeletionModProgress.dropTablePlanNodeId(53),
              deletionEntry,
              dataRegion.getDatabaseName()));

      targetTsFile.getModFileForWrite().close();
      assertTrue(sourceTsFile.getTsFile().exists());
      assertTrue(targetTsFile.getTsFile().exists());
      Assert.assertEquals(
          Collections.singletonList(deletionEntry),
          ModificationFile.readAllModifications(targetTsFile.getTsFile(), false));
    } finally {
      Assert.assertTrue(targetTsFile.remove());
    }
  }

  @Test
  public void testDropTableModProgressWhileClosingSharedFile() throws Exception {
    checkDropTableModProgressWhileClosingFile(true);
  }

  @Test
  public void testDropTableModProgressWhileClosingFile() throws Exception {
    checkDropTableModProgressWhileClosingFile(false);
  }

  private void checkDropTableModProgressWhileClosingFile(final boolean shareModFile)
      throws Exception {
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    dataRegion.insertTablet(genInsertTabletNode(10, 100));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final List<TsFileResource> resources = dataRegion.getTsFileManager().getTsFileList(true);
    Assert.assertEquals(2, resources.size());
    final CountDownLatch closeStarted = new CountDownLatch(1);
    final CountDownLatch allowClose = new CountDownLatch(1);
    final AtomicInteger writeCount = new AtomicInteger();
    final ModificationFile modFile =
        new ModificationFile(resources.get(0).getModFileForWrite().getFile(), true) {
          @Override
          public int hashCode() {
            // Separate HashSet buckets ensure the stream can split these two writes.
            return 0;
          }

          @Override
          public void write(final ModEntry entry) throws IOException {
            writeCount.incrementAndGet();
            super.write(entry);
          }

          @Override
          public void close() throws IOException {
            closeStarted.countDown();
            try {
              assertTrue(allowClose.await(10, TimeUnit.SECONDS));
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IOException(e);
            }
            super.close();
          }
        };
    for (final TsFileResource resource : resources) {
      assertTrue(resource.transformStatus(TsFileResourceStatus.COMPACTION_CANDIDATE));
      assertTrue(resource.transformStatus(TsFileResourceStatus.COMPACTING));
      if (shareModFile || resource == resources.get(0)) {
        resource.setExclusiveModFile(modFile);
      } else {
        resource.setExclusiveModFile(
            new ModificationFile(resource.getModFileForWrite().getFile(), true) {
              @Override
              public int hashCode() {
                return 15;
              }
            });
      }
    }

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<?> deletion =
          executor.submit(
              () -> {
                dataRegion.deleteByTable(dropTableNode(43));
                return null;
              });
      assertTrue(closeStarted.await(10, TimeUnit.SECONDS));
      Assert.assertFalse(deletion.isDone());
      // A successful write is still pending until close returns. With independent mod files,
      // the other file finishes while this one is blocked. Shared mod files are counted once.
      await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(
              () ->
                  Assert.assertEquals(
                      new TDropTableModProgress(shareModFile ? 0 : 1).setRemainingModFileCount(1),
                      dataRegion.getDropTableModProgress(43)));
      allowClose.countDown();
      deletion.get(10, TimeUnit.SECONDS);
      Assert.assertEquals(
          new TDropTableModProgress(shareModFile ? 1 : 2).setRemainingModFileCount(0),
          dataRegion.getDropTableModProgress(43));
      Assert.assertEquals(1, writeCount.get());
    } finally {
      allowClose.countDown();
      executor.shutdown();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDropTableModProgressDoesNotCountFailedClose() throws Exception {
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    assertTrue(resource.transformStatus(TsFileResourceStatus.COMPACTION_CANDIDATE));
    assertTrue(resource.transformStatus(TsFileResourceStatus.COMPACTING));
    final ModificationFile modFile = Mockito.spy(resource.getModFileForWrite());
    resource.setExclusiveModFile(modFile);
    Mockito.doThrow(new IOException()).when(modFile).close();
    try {
      Assert.assertThrows(IOException.class, () -> dataRegion.deleteByTable(dropTableNode(44)));
      Assert.assertEquals(
          new TDropTableModProgress(0).setRemainingModFileCount(1),
          dataRegion.getDropTableModProgress(44));
    } finally {
      Mockito.doCallRealMethod().when(modFile).close();
      modFile.close();
    }
  }

  @Test
  public void testTimeSeriesDeletionCountsDistinctModFiles() throws Exception {
    final String secondMeasurement = "s1";
    final TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, secondMeasurement, "20"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final ModificationFile modFile = Mockito.spy(resource.getModFileForWrite());
    resource.setExclusiveModFile(modFile);
    final long procedureId = 48;
    final AtomicInteger closeCount = new AtomicInteger();
    Mockito.doAnswer(
            invocation -> {
              if (closeCount.incrementAndGet() == 2) {
                Assert.assertEquals(
                    new TDropTableModProgress(1), dataRegion.getDropTableModProgress(procedureId));
              }
              return invocation.callRealMethod();
            })
        .when(modFile)
        .close();

    final DeleteDataNode deletion =
        new DeleteDataNode(
            SchemaDeletionModProgress.deleteTimeSeriesPlanNodeId(procedureId),
            Arrays.asList(
                new MeasurementPath(deviceId, measurementId),
                new MeasurementPath(deviceId, secondMeasurement)),
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    final TSStatus status = new DataExecutionVisitor().visitDeleteData(deletion, dataRegion);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    Assert.assertEquals(2, closeCount.get());
    Assert.assertEquals(2, resource.getAllModEntries().size());
    Assert.assertEquals(
        new TDropTableModProgress(1).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(procedureId, true));
    Assert.assertNull(dataRegion.getDropTableModProgress(procedureId));
  }

  @Test
  public void testRemoteConsensusTimeSeriesDeletionDoesNotRetainProgress() throws Exception {
    final TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final long procedureId = 50;
    final DeleteDataNode deletion =
        new DeleteDataNode(
            SchemaDeletionModProgress.deleteTimeSeriesPlanNodeId(procedureId),
            Collections.singletonList(new MeasurementPath(deviceId, measurementId)),
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    deletion.markAsGeneratedByRemoteConsensusLeader();

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(deletion, dataRegion);

    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    Assert.assertNull(dataRegion.getDropTableModProgress(procedureId));
  }

  @Test
  public void testRemoteConsensusTableDeletionDoesNotRetainProgress() throws Exception {
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    final long procedureId = 51;
    final RelationalDeleteDataNode deletion = dropTableNode(procedureId);
    deletion.markAsGeneratedByRemoteConsensusLeader();

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(deletion, dataRegion);

    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    Assert.assertNull(dataRegion.getDropTableModProgress(procedureId));
  }

  @Test
  public void testFailedTimeSeriesDeletionKeepsRemainingCountUnknownAndCanBeCleared()
      throws Exception {
    final TSRecord record = new TSRecord(deviceId, 1);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "10"));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final ModificationFile modFile = Mockito.spy(resource.getModFileForWrite());
    resource.setExclusiveModFile(modFile);
    Mockito.doThrow(new IOException()).when(modFile).close();

    final long procedureId = 49;
    final DeleteDataNode deletion =
        new DeleteDataNode(
            SchemaDeletionModProgress.deleteTimeSeriesPlanNodeId(procedureId),
            Collections.singletonList(new MeasurementPath(deviceId, measurementId)),
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    try {
      final TSStatus status = new DataExecutionVisitor().visitDeleteData(deletion, dataRegion);
      Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), status.getCode());
      final TDropTableModProgress progress = dataRegion.getDropTableModProgress(procedureId);
      Assert.assertEquals(0, progress.getWrittenModFileCount());
      Assert.assertFalse(progress.isSetRemainingModFileCount());
      Assert.assertEquals(progress, dataRegion.getDropTableModProgress(procedureId, true));
      Assert.assertNull(dataRegion.getDropTableModProgress(procedureId));
    } finally {
      Mockito.doCallRealMethod().when(modFile).close();
      modFile.close();
    }
  }

  @Test
  public void testActiveTimeSeriesModProgressIsNotEvicted() {
    final long firstProcedureId = 1000;
    final int progressCount = 129;
    for (int index = 0; index < progressCount; index++) {
      final long procedureId = firstProcedureId + index;
      dataRegion.startTimeSeriesModProgress(
          SchemaDeletionModProgress.deleteTimeSeriesPlanNodeId(procedureId));
    }

    Assert.assertEquals(
        new TDropTableModProgress(0), dataRegion.getDropTableModProgress(firstProcedureId));

    for (int index = 0; index < progressCount; index++) {
      final long procedureId = firstProcedureId + index;
      Assert.assertNotNull(dataRegion.getDropTableModProgress(procedureId, true));
      Assert.assertNull(dataRegion.getDropTableModProgress(procedureId));
    }
  }

  @Test
  public void testDropTableModProgressWithoutModFiles() throws Exception {
    dataRegion.deleteByTable(dropTableNode(45));
    Assert.assertEquals(
        new TDropTableModProgress(0).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(45));
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    dataRegion.deleteByTable(dropTableNode(46));
    Assert.assertFalse(resource.getTsFile().exists());
    Assert.assertEquals(
        new TDropTableModProgress(0).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(45, true));
    Assert.assertNull(dataRegion.getDropTableModProgress(45));
    Assert.assertEquals(
        new TDropTableModProgress(0).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(46));
  }

  private RelationalDeleteDataNode dropTableNode(final long procedureId) {
    return new RelationalDeleteDataNode(
        SchemaDeletionModProgress.dropTablePlanNodeId(procedureId),
        new TableDeletionEntry(
            new DeletionPredicate(StatementTestUtils.tableName()),
            new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE)),
        dataRegion.getDatabaseName());
  }

  @Test
  public void testFlushSpecifiedResource()
      throws IllegalPathException, WriteProcessException, ExecutionException, InterruptedException {
    for (int j = 100; j < 200; j++) {
      TSRecord record = new TSRecord(deviceId, j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource tsFileResourceSeq = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    Future<?> future = dataRegion.asyncCloseOneTsFileProcessor(tsFileResourceSeq);
    Future<?> future2 = dataRegion.asyncCloseOneTsFileProcessor(tsFileResourceSeq);
    assertTrue(future == future2 || future2 instanceof CompletableFuture);

    future.get();
    assertTrue(tsFileResourceSeq.isClosed());
  }

  @Test
  public void testFullFlushWaitsForRunningFlushManagerTask() throws Exception {
    final CountDownLatch flushManagerTaskBlocked = new CountDownLatch(1);
    final CountDownLatch allowFlushManagerTask = new CountDownLatch(1);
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
                flushManagerTaskBlocked.countDown();
                try {
                  allowFlushManagerTask.await();
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              }
            }));

    final TSRecord record = new TSRecord(deviceId, 100);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(100)));
    dataRegion.insert(buildInsertRowNodeByTSRecord(record));
    final TsFileProcessor tsFileProcessor =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next();
    final TsFileResource tsFileResource = tsFileProcessor.getTsFileResource();

    final CompletableFuture<Void> fullFlushFuture;
    try {
      tsFileProcessor.getWorkMemTable().setShouldFlush();
      tsFileProcessor.submitAFlushTask();
      Assert.assertTrue(flushManagerTaskBlocked.await(30, TimeUnit.SECONDS));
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
      Assert.assertTrue(tsFileProcessor.alreadyMarkedClosing());
      Assert.assertFalse(tsFileResource.isClosed());
    } finally {
      allowFlushManagerTask.countDown();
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

    final TSRecord firstRecord = new TSRecord(deviceId, 100);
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
      final TSRecord secondRecord = new TSRecord(deviceId, 101);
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
              assertTrue(allowClose.await(10, TimeUnit.SECONDS));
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
      assertTrue(waitStarted.await(10, TimeUnit.SECONDS));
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

  @Test
  public void testDropColumnModFileProgress() throws Exception {
    dataRegion.insertTablet(genInsertTabletNode(10, 0));
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    final TsFileResource resource = dataRegion.getTsFileManager().getTsFileList(true).get(0);
    final TableDeletionEntry deletion =
        new TableDeletionEntry(
            new DeletionPredicate(
                StatementTestUtils.tableName(), new NOP(), Collections.singletonList("m1")),
            new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE));
    dataRegion.deleteByTable(
        new RelationalDeleteDataNode(
            SchemaDeletionModProgress.dropTablePlanNodeId(47),
            deletion,
            dataRegion.getDatabaseName()));
    Assert.assertEquals(
        new TDropTableModProgress(1).setRemainingModFileCount(0),
        dataRegion.getDropTableModProgress(47));
    assertTrue(resource.getTsFile().exists());
    assertTrue(resource.anyModFileExists());
  }
}
