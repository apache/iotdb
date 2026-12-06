/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.commons.concurrent.ExceptionalCountDownLatch;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ArrayDeviceTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALRecoverManager;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionManager;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.DataPoint;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class LastFlushTimeMapTest {

  private DataRegion dataRegion;

  private String storageGroup = "root.vehicle.d0";
  private String measurementId = "s0";
  private String systemDir = TestConstant.OUTPUT_DATA_DIR.concat("info");

  @Before
  public void setUp() throws Exception {
    EnvironmentUtils.envSetUp();
    dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
    StorageEngine.getInstance().setDataRegion(new DataRegionId(0), dataRegion);
    CompactionTaskManager.getInstance().start();
  }

  @After
  public void tearDown() throws Exception {
    if (dataRegion != null) {
      dataRegion.syncDeleteDataFiles();
      StorageEngine.getInstance().deleteDataRegion(new DataRegionId(0));
    }
    EnvironmentUtils.cleanDir(TestConstant.OUTPUT_DATA_DIR);
    CompactionTaskManager.getInstance().stop();
    EnvironmentUtils.cleanEnv();
  }

  @Test
  public void testDeviceLastFlushTimeMap()
      throws IOException, IllegalPathException, WriteProcessException {
    TSRecord record = new TSRecord("root.vehicle.d0", 10000);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    record = new TSRecord("root.vehicle.d1", 9999);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 1; j <= 10; j++) {
      record = new TSRecord("root.vehicle.d0", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }

    dataRegion.syncCloseWorkingTsFileProcessors(false);
    Assert.assertEquals(
        10000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
  }

  @Test
  public void testPartitionLastFlushTimeMap()
      throws IOException, IllegalPathException, WriteProcessException {
    TSRecord record = new TSRecord("root.vehicle.d0", 10000);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    record = new TSRecord("root.vehicle.d1", 9999);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 1; j <= 10; j++) {
      record = new TSRecord("root.vehicle.d0", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertEquals(
        10000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
    Assert.assertEquals(
        9999,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d1")));

    dataRegion.getLastFlushTimeMap().degradeLastFlushTime(0);
    Assert.assertEquals(
        10000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
    Assert.assertEquals(
        10000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d1")));
  }

  @Test
  public void testClearFlushedTimeClearsMemoryCost() {
    HashLastFlushTimeMap lastFlushTimeMap = new HashLastFlushTimeMap();
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");

    lastFlushTimeMap.updateMultiDeviceFlushedTime(0, Collections.singletonMap(device, 100L));
    Assert.assertTrue(lastFlushTimeMap.getMemSize(0) > 0);
    lastFlushTimeMap.clearFlushedTime();
    Assert.assertEquals(0, lastFlushTimeMap.getMemSize(0));
  }

  @Test
  public void testUpgradeDeviceFlushTimeUsesMaximumAcrossResources() {
    final IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    final TsFileResource newerEndTimeResource = Mockito.mock(TsFileResource.class);
    final TsFileResource olderEndTimeResource = Mockito.mock(TsFileResource.class);
    Mockito.when(newerEndTimeResource.getDevices()).thenReturn(Collections.singleton(device));
    Mockito.when(newerEndTimeResource.getEndTime(device)).thenReturn(Optional.of(100L));
    Mockito.when(olderEndTimeResource.getDevices()).thenReturn(Collections.singleton(device));
    Mockito.when(olderEndTimeResource.getEndTime(device)).thenReturn(Optional.of(50L));

    dataRegion.getLastFlushTimeMap().clearFlushedTime();
    dataRegion.getLastFlushTimeMap().checkAndCreateFlushedTimePartition(0, true);
    dataRegion.upgradeAndUpdateDeviceLastFlushTime(
        0, Arrays.asList(newerEndTimeResource, olderEndTimeResource));

    Assert.assertEquals(100L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
  }

  @Test
  public void testRecoverLastFlushTimeMap()
      throws IOException, IllegalPathException, WriteProcessException, DataRegionException {
    TSRecord record = new TSRecord("root.vehicle.d0", 604_800_000);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    record = new TSRecord("root.vehicle.d0", 604_799_999);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(1000)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    for (int j = 1; j <= 10; j++) {
      record = new TSRecord("root.vehicle.d0", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    Assert.assertEquals(
        604_800_000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(1, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
    Assert.assertEquals(
        604_799_999,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));

    // recover from disk
    dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
    Assert.assertEquals(
        604_800_000,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(1, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
    Assert.assertEquals(
        604_799_999,
        dataRegion
            .getLastFlushTimeMap()
            .getFlushedTime(0, IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0")));
  }

  @Test
  public void testLastFlushedTimeWhenLargestTimestampInUnSeqSpace()
      throws IllegalPathException, WriteProcessException {
    String unseqDirPath =
        TestConstant.BASE_OUTPUT_PATH
            + "data"
            + File.separator
            + "unsequence"
            + File.separator
            + "root.vehicle"
            + File.separator
            + "0"
            + File.separator
            + "0";
    for (int j = 1; j <= 10; j++) {
      TSRecord record = new TSRecord("root.vehicle.d0", j);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(j)));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();

    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    File unseqResourceFile1 = new File(unseqDirPath + File.separator + "4-4-0-0.tsfile.resource");
    TsFileResource unseqResource1 = new TsFileResource();
    unseqResource1.setTimeIndex(new ArrayDeviceTimeIndex());
    unseqResource1.setFile(unseqResourceFile1);
    unseqResource1.updateStartTime(device, 1);
    unseqResource1.updateEndTime(device, 100);
    dataRegion.updateDeviceLastFlushTime(unseqResource1);

    File unseqResourceFile2 = new File(unseqDirPath + File.separator + "5-5-0-0.tsfile.resource");
    TsFileResource unseqResource2 = new TsFileResource();
    unseqResource2.setTimeIndex(new ArrayDeviceTimeIndex());
    unseqResource2.setFile(unseqResourceFile2);
    unseqResource2.updateStartTime(device, 1);
    unseqResource2.updateEndTime(device, 10);
    dataRegion.updateDeviceLastFlushTime(unseqResource2);

    File unseqResourceFile3 = new File(unseqDirPath + File.separator + "6-6-0-0.tsfile.resource");
    TsFileResource unseqResource3 = new TsFileResource();
    unseqResource3.setTimeIndex(new ArrayDeviceTimeIndex());
    unseqResource3.setFile(unseqResourceFile3);
    unseqResource3.updateStartTime(device, 1);
    unseqResource3.updateEndTime(device, 70);
    dataRegion.updateDeviceLastFlushTime(unseqResource3);

    Assert.assertEquals(100, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
    dataRegion.getLastFlushTimeMap().degradeLastFlushTime(0);
    Assert.assertEquals(100, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
  }

  @Test
  public void testUpgradeAfterDegradeKeepsPartitionMaximum() {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    HashLastFlushTimeMap lastFlushTimeMap = new HashLastFlushTimeMap();
    lastFlushTimeMap.updateMultiDeviceFlushedTime(0, Collections.singletonMap(device, 100L));
    lastFlushTimeMap.degradeLastFlushTime(0);
    Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(0));

    // the async recovery finishes after the partition has been degraded
    lastFlushTimeMap.upgradeAndUpdateMultiDeviceFlushedTime(
        0, Collections.singletonMap(device, 200L));

    Assert.assertEquals(200L, lastFlushTimeMap.getFlushedTime(0, device));
    // still degraded
    Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(0));
    IDeviceID otherDevice = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d1");
    Assert.assertEquals(200L, lastFlushTimeMap.getFlushedTime(0, otherDevice));
  }

  @Test
  public void testConcurrentUpdateAndDegrade() throws InterruptedException {
    final int partitionNum = 200;
    final int deviceNum = 1000;
    final HashLastFlushTimeMap lastFlushTimeMap = new HashLastFlushTimeMap();
    final IDeviceID[] devices = new IDeviceID[deviceNum];
    for (int i = 0; i < deviceNum; i++) {
      devices[i] = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d" + i);
    }
    final AtomicLong updatingPartition = new AtomicLong(-1);
    final AtomicBoolean finished = new AtomicBoolean(false);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    Thread updater =
        new Thread(
            () -> {
              try {
                for (int partition = 0; partition < partitionNum; partition++) {
                  updatingPartition.set(partition);
                  // update the devices one by one so that the degradation can interleave
                  for (int i = 0; i < deviceNum; i++) {
                    lastFlushTimeMap.updateMultiDeviceFlushedTime(
                        partition, Collections.singletonMap(devices[i], (long) i));
                  }
                  Map<IDeviceID, Long> batch = new HashMap<>();
                  for (int i = 0; i < deviceNum; i++) {
                    batch.put(devices[i], (long) i);
                  }
                  lastFlushTimeMap.updateMultiDeviceFlushedTime(partition, batch);
                }
              } catch (Throwable t) {
                failure.compareAndSet(null, t);
              } finally {
                finished.set(true);
              }
            });
    Thread degrader =
        new Thread(
            () -> {
              try {
                while (!finished.get()) {
                  long partition = updatingPartition.get();
                  if (partition >= 0) {
                    lastFlushTimeMap.degradeLastFlushTime(partition);
                  }
                }
              } catch (Throwable t) {
                failure.compareAndSet(null, t);
              }
            });
    updater.start();
    degrader.start();
    updater.join(60_000);
    degrader.join(60_000);

    Assert.assertNull(failure.get());
    for (int partition = 0; partition < partitionNum; partition++) {
      lastFlushTimeMap.degradeLastFlushTime(partition);
      // no update is lost, so the degraded partition flush time is the max of all devices
      Assert.assertEquals(deviceNum - 1L, lastFlushTimeMap.getFlushedTime(partition, devices[0]));
      Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(partition));
    }
  }

  @Test
  public void testDegradeDuringRecovery() throws Exception {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    long partitionInterval = TimePartitionUtils.getTimePartitionInterval();
    for (int partition = 0; partition < 3; partition++) {
      insertAndClose(partition * partitionInterval + 100);
    }

    long prevThreshold = getTimePartitionInfoMemoryThreshold();
    try {
      // only allows one partition to keep its device level flush time
      TimePartitionManager.getInstance().clear();
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(memSizeOfOneDevice());

      // recover from disk, while the old region with the same id is still in StorageEngine
      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);

      ILastFlushTimeMap lastFlushTimeMap = dataRegion.getLastFlushTimeMap();
      // the early partitions of the recovering region are degraded
      Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(0));
      Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(1));
      Assert.assertEquals(memSizeOfOneDevice(), lastFlushTimeMap.getMemSize(2));
      for (int partition = 0; partition < 3; partition++) {
        Assert.assertEquals(
            partition * partitionInterval + 100,
            lastFlushTimeMap.getFlushedTime(partition, device));
      }
      DataRegionId dataRegionId = new DataRegionId(0);
      Assert.assertNull(TimePartitionManager.getInstance().getTimePartitionInfo(dataRegionId, 0));
      Assert.assertNull(TimePartitionManager.getInstance().getTimePartitionInfo(dataRegionId, 1));
      Assert.assertNotNull(
          TimePartitionManager.getInstance().getTimePartitionInfo(dataRegionId, 2));
    } finally {
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(prevThreshold);
      TimePartitionManager.getInstance().clear();
    }
  }

  @Test
  public void testAsyncRecoveryAfterDegradeKeepsPartitionMaximum() throws Exception {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    long partitionInterval = TimePartitionUtils.getTimePartitionInterval();
    TsFileResource seqResource = insertAndClose(100);
    TsFileResource unseqResource = insertAndClose(200);
    TsFileResource laterPartitionResource = insertAndClose(partitionInterval + 100);
    Assert.assertEquals(0, seqResource.getTimePartition());
    Assert.assertEquals(0, unseqResource.getTimePartition());
    Assert.assertEquals(1, laterPartitionResource.getTimePartition());

    // partition 0: a sequence file ends at 100 and an unsequence file ends at 200
    // partition 1: an unsequence file, recovered after partition 0
    moveToUnsequenceDir(unseqResource);
    moveToUnsequenceDir(laterPartitionResource);
    // only the unsequence file of partition 0 has a FileTimeIndexCache entry, so that it is
    // recovered asynchronously
    writeFileTimeIndexCache(unseqResource);

    long prevThreshold = getTimePartitionInfoMemoryThreshold();
    try {
      TimePartitionManager.getInstance().clear();
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(memSizeOfOneDevice());

      // recovering partition 0's async unseq file degrades partition 0's DeviceLastFlushTime and
      // merges the FileTimeIndexCache max (200) immediately, before async recovery runs
      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
      Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(200L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));

      // Even before async recovery completes, 150 must be routed to an unsequence writer
      TSRecord earlyRecord = new TSRecord("root.vehicle.d0", 150);
      earlyRecord.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "150"));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(earlyRecord));
      Assert.assertTrue(dataRegion.getWorkSequenceTsFileProcessors().isEmpty());
      Assert.assertEquals(1, dataRegion.getWorkUnsequenceTsFileProcessors().size());
      dataRegion.syncCloseAllWorkingTsFileProcessors();

      List<Callable<Void>> asyncRecoverTasks =
          new ArrayList<>(dataRegion.getAsyncTsFileResourceRecoverTaskList());
      Assert.assertFalse(asyncRecoverTasks.isEmpty());
      for (Callable<Void> task : asyncRecoverTasks) {
        task.call();
      }
      dataRegion.clearAsyncTsFileResourceRecoverTaskList();

      Assert.assertEquals(200L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
      Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));

      // After async recovery completes, 160 is still not larger than 200 -> unsequence writer
      TSRecord record = new TSRecord("root.vehicle.d0", 160);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "160"));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
      Assert.assertTrue(dataRegion.getWorkSequenceTsFileProcessors().isEmpty());
      Assert.assertEquals(1, dataRegion.getWorkUnsequenceTsFileProcessors().size());
    } finally {
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(prevThreshold);
      TimePartitionManager.getInstance().clear();
    }
  }

  @Test
  public void testUpdatePartitionFlushedTimeDegradesExistingDeviceMapWithoutEviction()
      throws Exception {
    IDeviceID device0 = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    insertAndClose(100);

    // Build an unsequence file with 10 devices ending at 200 in the same partition 0
    for (int i = 0; i < 10; i++) {
      TSRecord record = new TSRecord("root.vehicle.d" + i, 200);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "200"));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }
    TsFileResource unseqResource =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next().getTsFileResource();
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    moveToUnsequenceDir(unseqResource);
    // Only the unseq file is in FileTimeIndexCache (sync seq + async unseq in partition 0)
    writeFileTimeIndexCache(unseqResource);

    long prevThreshold = getTimePartitionInfoMemoryThreshold();
    try {
      TimePartitionManager.getInstance().clear();
      // Large budget so TimePartitionManager does not evict partition 0 during recover()
      TimePartitionManager.getInstance()
          .setTimePartitionInfoMemoryThreshold(100 * memSizeOfOneDevice());

      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
      // Partition 0's DeviceLastFlushTime was degraded to PartitionLastFlushTime(200)
      Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(200L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device0));
      Assert.assertEquals(Long.BYTES, getTimePartitionInfoUsedMemory());
      TimePartitionInfo info =
          TimePartitionManager.getInstance().getTimePartitionInfo(new DataRegionId(0), 0L);
      Assert.assertNotNull(info);

      // Run async recovery: partition 0 stays degraded at Long.BYTES without unaccounted growth
      List<Callable<Void>> asyncRecoverTasks =
          new ArrayList<>(dataRegion.getAsyncTsFileResourceRecoverTaskList());
      Assert.assertFalse(asyncRecoverTasks.isEmpty());
      for (Callable<Void> task : asyncRecoverTasks) {
        task.call();
      }
      dataRegion.clearAsyncTsFileResourceRecoverTaskList();

      Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(200L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device0));
      Assert.assertEquals(Long.BYTES, getTimePartitionInfoUsedMemory());
    } finally {
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(prevThreshold);
      TimePartitionManager.getInstance().clear();
    }
  }

  @Test
  public void testUpgradeOnPartitionLastFlushTimeUsesTimeIndexWithoutDeviceScan() {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    TsFileResource resource = Mockito.mock(TsFileResource.class);
    Mockito.when(resource.getTimeIndex()).thenReturn(new FileTimeIndex(10L, 250L));

    dataRegion.getLastFlushTimeMap().clearFlushedTime();
    dataRegion.getLastFlushTimeMap().updatePartitionFlushedTime(0, 100L);
    Assert.assertTrue(dataRegion.getLastFlushTimeMap().isPartitionLastFlushTime(0));

    dataRegion.upgradeAndUpdateDeviceLastFlushTime(0, Collections.singletonList(resource));

    Assert.assertEquals(250L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
    Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));
    Mockito.verify(resource, Mockito.never()).getDevices();
  }

  @Test
  public void testDegradeLastFlushTimeReturnsBoolean() {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    HashLastFlushTimeMap map = new HashLastFlushTimeMap();

    // Absent partition -> false
    Assert.assertFalse(map.degradeLastFlushTime(99));

    // Empty update is a no-op
    map.updateMultiDeviceFlushedTime(2, Collections.emptyMap());
    Assert.assertEquals(0, map.getMemSize(2));
    Assert.assertFalse(map.degradeLastFlushTime(2));

    // DeviceLastFlushTime -> true once, false thereafter
    map.updateMultiDeviceFlushedTime(0, Collections.singletonMap(device, 100L));
    Assert.assertFalse(map.isPartitionLastFlushTime(0));
    Assert.assertTrue(map.degradeLastFlushTime(0));
    Assert.assertTrue(map.isPartitionLastFlushTime(0));
    Assert.assertEquals(Long.BYTES, map.getMemSize(0));
    Assert.assertFalse(map.degradeLastFlushTime(0));

    // PartitionLastFlushTime from updatePartitionFlushedTime -> false
    map.updatePartitionFlushedTime(1, 200L);
    Assert.assertTrue(map.isPartitionLastFlushTime(1));
    Assert.assertFalse(map.degradeLastFlushTime(1));
  }

  @Test
  public void testUnsealedTsFileRecoveryRegistersAndDegradesPartitions() throws Exception {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    long partitionInterval = TimePartitionUtils.getTimePartitionInterval();
    TsFileResource resource0 = insertAndClose(100);
    TsFileResource resource1 = insertAndClose(partitionInterval + 100);

    // Delete both .resource files so both partitions only have unsealed TsFiles
    File resourceFile0 = new File(resource0.getTsFilePath() + TsFileResource.RESOURCE_SUFFIX);
    File resourceFile1 = new File(resource1.getTsFilePath() + TsFileResource.RESOURCE_SUFFIX);
    Assert.assertTrue(resourceFile0.delete());
    Assert.assertTrue(resourceFile1.delete());

    long prevThreshold = getTimePartitionInfoMemoryThreshold();
    AtomicReference<Throwable> walRecoverFailure = new AtomicReference<>();
    try {
      TimePartitionManager.getInstance().clear();
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(memSizeOfOneDevice());
      WALRecoverManager.getInstance().clear();
      WALRecoverManager.getInstance()
          .setAllDataRegionScannedLatch(new ExceptionalCountDownLatch(1));

      Thread walRecoverThread =
          new Thread(
              () -> {
                try {
                  WALRecoverManager.getInstance().recover();
                } catch (Throwable t) {
                  walRecoverFailure.set(t);
                }
              });
      walRecoverThread.start();
      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
      walRecoverThread.join(60_000);
      Assert.assertNull(walRecoverFailure.get());

      ILastFlushTimeMap lastFlushTimeMap = dataRegion.getLastFlushTimeMap();
      // Partition 0 (only unsealed TsFile) was registered, accounted, and degraded when partition 1
      // exceeded the 1-device budget
      Assert.assertEquals(Long.BYTES, lastFlushTimeMap.getMemSize(0));
      Assert.assertEquals(100L, lastFlushTimeMap.getFlushedTime(0, device));
      Assert.assertEquals(memSizeOfOneDevice(), lastFlushTimeMap.getMemSize(1));
      Assert.assertEquals(partitionInterval + 100, lastFlushTimeMap.getFlushedTime(1, device));

      DataRegionId dataRegionId = new DataRegionId(0);
      Assert.assertNull(TimePartitionManager.getInstance().getTimePartitionInfo(dataRegionId, 0));
      Assert.assertNotNull(
          TimePartitionManager.getInstance().getTimePartitionInfo(dataRegionId, 1));
      Assert.assertEquals(memSizeOfOneDevice(), getTimePartitionInfoUsedMemory());
    } finally {
      WALRecoverManager.getInstance().clear();
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(prevThreshold);
      TimePartitionManager.getInstance().clear();
    }
  }

  @Test
  public void testSingleOversizedPartitionStaysDegradedAfterRecovery() throws Exception {
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");
    insertAndClose(100);

    long prevThreshold = getTimePartitionInfoMemoryThreshold();
    try {
      TimePartitionManager.getInstance().clear();
      // Even a single partition exceeds the budget, so it is degraded during recover()
      TimePartitionManager.getInstance()
          .setTimePartitionInfoMemoryThreshold(memSizeOfOneDevice() - 1);

      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);

      Assert.assertEquals(Long.BYTES, dataRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(100L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
      // Must not be re-registered after degradation
      Assert.assertNull(
          TimePartitionManager.getInstance().getTimePartitionInfo(new DataRegionId(0), 0));
      Assert.assertEquals(0L, getTimePartitionInfoUsedMemory());
    } finally {
      TimePartitionManager.getInstance().setTimePartitionInfoMemoryThreshold(prevThreshold);
      TimePartitionManager.getInstance().clear();
    }
  }

  @Test
  public void testReplacementRegionDegradesOldRegionMap() throws Exception {
    for (int i = 0; i < 10; i++) {
      TSRecord record = new TSRecord("root.vehicle.d" + i, 100);
      record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, "100"));
      dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    }
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    IDeviceID device = IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0");

    try {
      TimePartitionManager.getInstance().clear();
      // the old region, recovered from disk and registered in StorageEngine
      DataRegion oldRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);
      StorageEngine.getInstance().setDataRegion(new DataRegionId(0), oldRegion);
      long memSizeOfPartition = oldRegion.getLastFlushTimeMap().getMemSize(0);
      Assert.assertTrue(memSizeOfPartition > Long.BYTES);

      // the replacement region (e.g. loaded from a snapshot) is recovered while the old region is
      // still in StorageEngine
      dataRegion = new DataRegionTest.DummyDataRegion(systemDir, storageGroup);

      // the old map is degraded instead of staying on the heap without being accounted
      Assert.assertEquals(Long.BYTES, oldRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(100L, oldRegion.getLastFlushTimeMap().getFlushedTime(0, device));
      Assert.assertEquals(memSizeOfPartition, dataRegion.getLastFlushTimeMap().getMemSize(0));
      Assert.assertEquals(100L, dataRegion.getLastFlushTimeMap().getFlushedTime(0, device));
    } finally {
      TimePartitionManager.getInstance().clear();
    }
  }

  private TsFileResource insertAndClose(long time)
      throws IllegalPathException, WriteProcessException {
    TSRecord record = new TSRecord("root.vehicle.d0", time);
    record.addTuple(DataPoint.getDataPoint(TSDataType.INT32, measurementId, String.valueOf(time)));
    dataRegion.insert(DataRegionTest.buildInsertRowNodeByTSRecord(record));
    TsFileResource resource =
        dataRegion.getWorkSequenceTsFileProcessors().iterator().next().getTsFileResource();
    dataRegion.syncCloseAllWorkingTsFileProcessors();
    return resource;
  }

  private static long getTimePartitionInfoMemoryThreshold() {
    return IoTDBDescriptor.getInstance()
        .getMemoryConfig()
        .getTimePartitionInfoMemoryManager()
        .getTotalMemorySizeInBytes();
  }

  private static long getTimePartitionInfoUsedMemory() {
    return IoTDBDescriptor.getInstance()
        .getMemoryConfig()
        .getTimePartitionInfoMemoryManager()
        .getUsedMemorySizeInBytes();
  }

  private static long memSizeOfOneDevice() {
    HashLastFlushTimeMap lastFlushTimeMap = new HashLastFlushTimeMap();
    lastFlushTimeMap.updateMultiDeviceFlushedTime(
        0,
        Collections.singletonMap(IDeviceID.Factory.DEFAULT_FACTORY.create("root.vehicle.d0"), 0L));
    return lastFlushTimeMap.getMemSize(0);
  }

  private static void moveToUnsequenceDir(TsFileResource resource) throws IOException {
    File tsFile = resource.getTsFile();
    File partitionDir = tsFile.getParentFile();
    File regionDir = partitionDir.getParentFile();
    File databaseDir = regionDir.getParentFile();
    File sequenceDir = databaseDir.getParentFile();
    Assert.assertEquals(IoTDBConstant.SEQUENCE_FOLDER_NAME, sequenceDir.getName());
    File targetDir =
        new File(
            new File(
                new File(
                    new File(sequenceDir.getParentFile(), IoTDBConstant.UNSEQUENCE_FOLDER_NAME),
                    databaseDir.getName()),
                regionDir.getName()),
            partitionDir.getName());
    Assert.assertTrue(targetDir.isDirectory() || targetDir.mkdirs());
    Files.move(tsFile.toPath(), new File(targetDir, tsFile.getName()).toPath());
    File resourceFile = new File(tsFile.getPath() + TsFileResource.RESOURCE_SUFFIX);
    Files.move(resourceFile.toPath(), new File(targetDir, resourceFile.getName()).toPath());
  }

  private void writeFileTimeIndexCache(TsFileResource... resources) throws IOException {
    // the FileTimeIndexCache read by DataRegion#recover()
    File cacheFile = new File(new File(systemDir, "0"), "FileTimeIndexCache_0");
    ByteBuffer buffer =
        ByteBuffer.allocate(TsFileResource.getFileTimeIndexSerializedSize() * resources.length);
    for (TsFileResource resource : resources) {
      resource.serializeFileTimeIndexToByteBuffer(buffer);
    }
    buffer.flip();
    try (FileChannel channel =
        FileChannel.open(
            cacheFile.toPath(),
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING)) {
      channel.write(buffer);
    }
  }
}
