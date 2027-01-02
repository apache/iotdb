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

package org.apache.iotdb.db.storageengine.rescon.memory;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.db.conf.DataNodeMemoryConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;

import org.apache.tsfile.exception.write.WriteProcessException;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TimePartitionManagerTest {

  private final TimePartitionManager timePartitionManager = TimePartitionManager.getInstance();
  private static final DataNodeMemoryConfig MEMORY_CONFIG =
      IoTDBDescriptor.getInstance().getMemoryConfig();
  private long prevTimePartitionInfoMemoryThreshold;

  public TimePartitionManagerTest() throws QueryProcessException {}

  @Before
  public void setUp() throws IOException, WriteProcessException, MetadataException {
    prevTimePartitionInfoMemoryThreshold =
        MEMORY_CONFIG.getTimePartitionInfoMemoryManager().getTotalMemorySizeInBytes();
    timePartitionManager.setTimePartitionInfoMemoryThreshold(100L);
  }

  @After
  public void tearDown() throws IOException, StorageEngineException {
    timePartitionManager.setTimePartitionInfoMemoryThreshold(prevTimePartitionInfoMemoryThreshold);
    timePartitionManager.clear();
  }

  @Test
  public void testUpdate() {
    TimePartitionInfo timePartitionInfo =
        new TimePartitionInfo(new DataRegionId(1), 0L, true, Long.MAX_VALUE, 0);
    timePartitionManager.registerTimePartitionInfo(timePartitionInfo);

    timePartitionManager.updateAfterFlushing(new DataRegionId(1), 0L, 100L, 100L, false);

    TimePartitionInfo timePartitionInfo1 =
        timePartitionManager.getTimePartitionInfo(new DataRegionId(1), 0L);

    assertEquals(timePartitionInfo1.lastSystemFlushTime, 100L);
    assertEquals(timePartitionInfo1.memSize, 100);
    assertFalse(timePartitionInfo1.isActive);

    timePartitionManager.updateAfterOpeningTsFileProcessor(new DataRegionId(1), 0L);
    TimePartitionInfo timePartitionInfo2 =
        timePartitionManager.getTimePartitionInfo(new DataRegionId(1), 0L);
    assertTrue(timePartitionInfo2.isActive);
  }

  @Test
  public void testUpdateAfterFlushingRemovesAlreadyDegradedPartitionInfo() {
    final DataRegionId dataRegionId = new DataRegionId(999);
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(dataRegion.isFlushTimeMapDegraded(10L)).thenReturn(true);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 60L, dataRegion));
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, Long.BYTES, false);

    Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testMemoryControl() {
    for (int i = 0; i < 5; i++) {
      TimePartitionInfo timePartitionInfo =
          new TimePartitionInfo(new DataRegionId(i), 0L, true, Long.MAX_VALUE, 0);
      timePartitionManager.registerTimePartitionInfo(timePartitionInfo);
    }
    timePartitionManager.updateAfterFlushing(new DataRegionId(0), 0L, 100L, 20L, false);
    timePartitionManager.updateAfterFlushing(new DataRegionId(1), 0L, 101L, 20L, true);
    timePartitionManager.updateAfterFlushing(new DataRegionId(2), 0L, 102L, 20L, false);
    timePartitionManager.updateAfterFlushing(new DataRegionId(3), 0L, 103L, 20L, false);
    timePartitionManager.updateAfterFlushing(new DataRegionId(4), 0L, 104L, 20L, true);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(new DataRegionId(0), 1L, true, Long.MAX_VALUE, 0));

    timePartitionManager.updateAfterFlushing(new DataRegionId(0), 1L, 105L, 20L, true);

    Assert.assertNull(timePartitionManager.getTimePartitionInfo(new DataRegionId(0), 0L));

    timePartitionManager.updateAfterFlushing(new DataRegionId(0), 1L, 106L, 40L, true);

    Assert.assertNull(timePartitionManager.getTimePartitionInfo(new DataRegionId(2), 0L));

    timePartitionManager.updateAfterFlushing(new DataRegionId(0), 1L, 107L, 60L, true);

    Assert.assertNull(timePartitionManager.getTimePartitionInfo(new DataRegionId(3), 0L));

    timePartitionManager.removeTimePartitionInfo(new DataRegionId(4));
    Assert.assertNull(timePartitionManager.getTimePartitionInfo(new DataRegionId(4), 0L));
  }

  @Test
  public void testCompareTimePartitionInfo() {
    TimePartitionInfo timePartitionInfo =
        new TimePartitionInfo(new DataRegionId(1), 0L, true, 100, 0);
    TimePartitionInfo timePartitionInfo1 =
        new TimePartitionInfo(new DataRegionId(1), 0L, false, 100, 0);
    Assert.assertEquals(1, timePartitionInfo.comparePriority(timePartitionInfo1));
    TimePartitionInfo timePartitionInfo2 =
        new TimePartitionInfo(new DataRegionId(1), 1L, true, 100, 0);
    Assert.assertEquals(-1, timePartitionInfo.comparePriority(timePartitionInfo2));
    TimePartitionInfo timePartitionInfo3 =
        new TimePartitionInfo(new DataRegionId(1), 0L, true, 101, 0);
    Assert.assertEquals(-1, timePartitionInfo.comparePriority(timePartitionInfo3));
  }

  @Test
  public void testDegradeBeforeStorageEngineRegistration() {
    DataRegion mockDataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(mockDataRegion.degradeFlushTimeMap(10L)).thenReturn(true);
    DataRegionId dataRegionId = new DataRegionId(999);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, mockDataRegion));
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 11L, false, Long.MAX_VALUE, 0, mockDataRegion));

    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
    timePartitionManager.updateAfterFlushing(dataRegionId, 11L, 101L, 60L, false);

    Mockito.verify(mockDataRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Mockito.verify(mockDataRegion, Mockito.never()).degradeFlushTimeMap(11L);
    Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
    Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 11L));
  }

  @Test
  public void testDegradePrefersRegisteredDataRegionOverStorageEngine() {
    DataRegionId dataRegionId = new DataRegionId(999);
    // e.g. the old region that is still in StorageEngine while a new region with the same id is
    // being recovered for snapshot loading
    DataRegion regionInStorageEngine = Mockito.mock(DataRegion.class);
    Mockito.when(regionInStorageEngine.getDataRegionIdString()).thenReturn("999");
    DataRegion registeringRegion = Mockito.mock(DataRegion.class);
    Mockito.when(registeringRegion.degradeFlushTimeMap(10L)).thenReturn(true);
    StorageEngine.getInstance().setDataRegion(dataRegionId, regionInStorageEngine);
    try {
      timePartitionManager.registerTimePartitionInfo(
          new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, registeringRegion));
      timePartitionManager.registerTimePartitionInfo(
          new TimePartitionInfo(dataRegionId, 11L, false, Long.MAX_VALUE, 0, registeringRegion));

      timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
      timePartitionManager.updateAfterFlushing(dataRegionId, 11L, 101L, 60L, false);

      Mockito.verify(registeringRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
      Mockito.verify(registeringRegion, Mockito.never()).degradeFlushTimeMap(11L);
      Mockito.verify(regionInStorageEngine, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
      Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
      Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 11L));
    } finally {
      StorageEngine.getInstance().reset();
    }
  }

  @Test
  public void testFailedDegradeKeepsTimePartitionInfoAndMemory() {
    DataRegion failingDataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(new IllegalStateException("mock degrade failure"))
        .when(failingDataRegion)
        .degradeFlushTimeMap(10L);
    Mockito.when(failingDataRegion.degradeFlushTimeMap(11L)).thenReturn(true);
    DataRegionId dataRegionId = new DataRegionId(999);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, failingDataRegion));
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 11L, false, Long.MAX_VALUE, 0, failingDataRegion));

    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
    timePartitionManager.updateAfterFlushing(dataRegionId, 11L, 101L, 60L, false);

    // partition 10 failed to degrade, so partition 11 is degraded instead
    Mockito.verify(failingDataRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Mockito.verify(failingDataRegion, Mockito.times(1)).degradeFlushTimeMap(11L);
    TimePartitionInfo keptInfo = timePartitionManager.getTimePartitionInfo(dataRegionId, 10L);
    Assert.assertNotNull(keptInfo);
    Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 11L));
    // only the memory of the degraded partition is released
    Assert.assertEquals(
        keptInfo.memSize, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testReentrantDegradeReleasesTimePartitionMemoryOnce() {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final DataRegionId dataRegionId = new DataRegionId(999);
    final AtomicInteger degradeCallCount = new AtomicInteger();
    Mockito.when(dataRegion.getDataRegionId()).thenReturn(dataRegionId.getId());
    Mockito.when(dataRegion.isFlushTimeMapDegraded(10L)).thenReturn(true);
    Mockito.when(dataRegion.degradeFlushTimeMap(10L))
        .thenAnswer(
            invocation -> {
              if (degradeCallCount.getAndIncrement() == 0) {
                timePartitionManager.retryDegradeLastFlushTime(dataRegion, 10L);
                return false;
              }
              return true;
            });

    timePartitionManager.setTimePartitionInfoMemoryThreshold(64L);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 64L, dataRegion));
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(new DataRegionId(1000), 11L, false, Long.MAX_VALUE, 64L));

    timePartitionManager.updateAfterFlushing(new DataRegionId(1000), 11L, 100L, 64L, false);

    Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
    Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(new DataRegionId(1000), 11L));
    Assert.assertEquals(
        64L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    Mockito.verify(dataRegion, Mockito.times(2)).degradeFlushTimeMap(10L);
  }

  @Test
  public void testReentrantReplacedDegradeReleasesTimePartitionMemoryOnce() {
    final DataRegionId dataRegionId = new DataRegionId(999);
    final DataRegion oldDataRegion = Mockito.mock(DataRegion.class);
    final DataRegion newDataRegion = Mockito.mock(DataRegion.class);
    final AtomicInteger degradeCallCount = new AtomicInteger();
    Mockito.when(oldDataRegion.getDataRegionId()).thenReturn(dataRegionId.getId());
    Mockito.when(oldDataRegion.isFlushTimeMapDegraded(10L))
        .thenAnswer(invocation -> degradeCallCount.get() >= 3);
    Mockito.when(oldDataRegion.degradeFlushTimeMap(10L))
        .thenAnswer(
            invocation -> {
              final int callCount = degradeCallCount.incrementAndGet();
              if (callCount == 2) {
                timePartitionManager.retryDegradeLastFlushTime(oldDataRegion, 10L);
                return false;
              }
              return callCount >= 3;
            });

    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 64L, oldDataRegion));
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0L, newDataRegion));
    timePartitionManager.setTimePartitionInfoMemoryThreshold(0L);

    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 0L, false);

    Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    Mockito.verify(oldDataRegion, Mockito.times(3)).degradeFlushTimeMap(10L);
  }

  @Test
  public void testRegisterAccountsMemoryOfReplacedTimePartitionInfo() {
    DataRegionId dataRegionId = new DataRegionId(999);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0));
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // replaced by the entry of a new region with the same id, e.g. after snapshot loading
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0));
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // registered with a non-zero memory size
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 11L, false, Long.MAX_VALUE, Long.BYTES));
    Assert.assertEquals(
        Long.BYTES, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    timePartitionManager.removeTimePartitionInfo(dataRegionId);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testReplacedByAnotherRegionDegradesOldRegion() {
    DataRegionId dataRegionId = new DataRegionId(999);
    DataRegion oldRegion = Mockito.mock(DataRegion.class);
    Mockito.when(oldRegion.degradeFlushTimeMap(10L)).thenReturn(true);
    DataRegion newRegion = Mockito.mock(DataRegion.class);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, oldRegion));
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);

    // the replacement region (e.g. loaded from a snapshot) registers the same partition while the
    // old region is still alive
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, newRegion));
    // the old map is degraded together with releasing its accounting
    Mockito.verify(oldRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 101L, 60L, false);
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    Mockito.verify(newRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
  }

  @Test
  public void testReplacedRegionKeepsAccountedIfDegradeFails() {
    DataRegionId dataRegionId = new DataRegionId(999);
    DataRegion oldRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(new IllegalStateException("mock degrade failure"))
        .when(oldRegion)
        .degradeFlushTimeMap(10L);
    DataRegion newRegion = Mockito.mock(DataRegion.class);
    Mockito.when(newRegion.degradeFlushTimeMap(10L)).thenReturn(true);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, oldRegion));
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);

    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, newRegion));
    // the old map is still on the heap, so its memory stays accounted
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // over the threshold together with the old map, so the new map is degraded
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 101L, 60L, false);
    Mockito.verify(newRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // removing the region releases the charge of the replaced entry exactly once
    timePartitionManager.removeTimePartitionInfo(dataRegionId);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // an unrelated partition is not degraded because of the stale charge
    DataRegionId unrelatedRegionId = new DataRegionId(1000);
    DataRegion unrelatedRegion = Mockito.mock(DataRegion.class);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(unrelatedRegionId, 0L, false, Long.MAX_VALUE, 0, unrelatedRegion));
    timePartitionManager.updateAfterFlushing(unrelatedRegionId, 0L, 102L, 60L, false);
    Mockito.verify(unrelatedRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    timePartitionManager.removeTimePartitionInfo(unrelatedRegionId);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testReplacedRegionIsDegradedByLaterEviction() {
    DataRegionId dataRegionId = new DataRegionId(999);
    DataRegion oldRegion = Mockito.mock(DataRegion.class);
    // fails only for the first time
    Mockito.doThrow(new IllegalStateException("mock degrade failure"))
        .doReturn(true)
        .when(oldRegion)
        .degradeFlushTimeMap(10L);
    DataRegion newRegion = Mockito.mock(DataRegion.class);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, oldRegion));
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, newRegion));
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // the next eviction retries the replaced entry before the registered entries
    DataRegionId unrelatedRegionId = new DataRegionId(1000);
    DataRegion unrelatedRegion = Mockito.mock(DataRegion.class);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(unrelatedRegionId, 0L, false, Long.MAX_VALUE, 0, unrelatedRegion));
    timePartitionManager.updateAfterFlushing(unrelatedRegionId, 0L, 101L, 60L, false);

    Mockito.verify(oldRegion, Mockito.times(2)).degradeFlushTimeMap(10L);
    Mockito.verify(unrelatedRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
    Mockito.verify(newRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    // released exactly once: removing the region only releases the registered entries
    timePartitionManager.removeTimePartitionInfo(dataRegionId);
    timePartitionManager.removeTimePartitionInfo(unrelatedRegionId);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testReplacedRegionIsReleasedAfterCollected() throws Exception {
    DataRegionId dataRegionId = new DataRegionId(999);
    DataRegion newRegion = Mockito.mock(DataRegion.class);
    AtomicReference<WeakReference<DataRegion>> oldRegionRefHolder = new AtomicReference<>();
    // create and use the old region in another thread, so that no thread local of Mockito keeps
    // a strong reference to it
    Thread thread =
        new Thread(
            () -> {
              DataRegion oldRegion = Mockito.mock(DataRegion.class);
              Mockito.doThrow(new IllegalStateException("mock degrade failure"))
                  .when(oldRegion)
                  .degradeFlushTimeMap(10L);
              timePartitionManager.registerTimePartitionInfo(
                  new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, oldRegion));
              timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
              timePartitionManager.registerTimePartitionInfo(
                  new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, newRegion));
              oldRegionRefHolder.set(new WeakReference<>(oldRegion));
            });
    thread.start();
    thread.join();
    WeakReference<DataRegion> oldRegionRef = oldRegionRefHolder.get();
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());

    for (int i = 0; i < 100 && oldRegionRef.get() != null; i++) {
      System.gc();
      Thread.sleep(50);
    }
    Assume.assumeTrue("the old region is not garbage collected", oldRegionRef.get() == null);

    // the charge of the collected region is released without degrading other partitions
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 101L, 30L, false);
    Mockito.verify(newRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
    Assert.assertEquals(
        30L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testReRegisteredBySameRegionDoesNotDegrade() {
    DataRegionId dataRegionId = new DataRegionId(999);
    DataRegion dataRegion = Mockito.mock(DataRegion.class);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0, dataRegion));
    timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);

    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 60L, dataRegion));
    Mockito.verify(dataRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
    Assert.assertEquals(
        60L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
  }

  @Test
  public void testEqualPriorityAcrossDataRegions() {
    DataRegionId firstId = new DataRegionId(1001);
    DataRegionId secondId = new DataRegionId(1002);
    DataRegion firstRegion = Mockito.mock(DataRegion.class);
    DataRegion secondRegion = Mockito.mock(DataRegion.class);
    Mockito.when(firstRegion.degradeFlushTimeMap(10L)).thenReturn(true);
    Mockito.when(secondRegion.degradeFlushTimeMap(10L)).thenReturn(true);

    timePartitionManager.setTimePartitionInfoMemoryThreshold(1_000L);
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(firstId, 10L, false, Long.MAX_VALUE, 0L, firstRegion));
    timePartitionManager.registerTimePartitionInfo(
        new TimePartitionInfo(secondId, 10L, false, Long.MAX_VALUE, 0L, secondRegion));
    // same partition id and the same flush time, e.g. recovered in parallel in one millisecond
    timePartitionManager.updateAfterFlushing(firstId, 10L, 100L, 60L, false);
    timePartitionManager.updateAfterFlushing(secondId, 10L, 100L, 60L, false);

    timePartitionManager.setTimePartitionInfoMemoryThreshold(50L);
    timePartitionManager.updateAfterFlushing(firstId, 10L, 100L, 60L, false);

    Mockito.verify(firstRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Mockito.verify(secondRegion, Mockito.times(1)).degradeFlushTimeMap(10L);
    Assert.assertEquals(
        0L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    Assert.assertNull(timePartitionManager.getTimePartitionInfo(firstId, 10L));
    Assert.assertNull(timePartitionManager.getTimePartitionInfo(secondId, 10L));
  }

  @Test
  public void testComparePriorityTieBreaksByDataRegion() {
    TimePartitionInfo first = new TimePartitionInfo(new DataRegionId(1), 10L, false, 100L, 0);
    TimePartitionInfo second = new TimePartitionInfo(new DataRegionId(2), 10L, false, 100L, 0);
    Assert.assertTrue(first.comparePriority(second) < 0);
    Assert.assertTrue(second.comparePriority(first) > 0);
    Assert.assertEquals(
        0, first.comparePriority(new TimePartitionInfo(new DataRegionId(1), 10L, false, 100L, 0)));
  }

  @Test
  public void testCollectedOwnerInMapReleasedWithoutEvictingLiveOrFallingBackToStorageEngine()
      throws Exception {
    DataRegionId oldRegionId = new DataRegionId(1001);
    DataRegionId liveRegionId = new DataRegionId(1002);
    DataRegion replacementInStorageEngine = Mockito.mock(DataRegion.class);
    Mockito.when(replacementInStorageEngine.getDataRegionIdString()).thenReturn("1001");
    DataRegion liveRegion = Mockito.mock(DataRegion.class);

    timePartitionManager.setTimePartitionInfoMemoryThreshold(350L);
    StorageEngine.getInstance().setDataRegion(oldRegionId, replacementInStorageEngine);
    try {
      AtomicReference<WeakReference<DataRegion>> oldOwnerRefHolder = new AtomicReference<>();
      Thread thread =
          new Thread(
              () -> {
                DataRegion oldOwner = Mockito.mock(DataRegion.class);
                timePartitionManager.registerTimePartitionInfo(
                    new TimePartitionInfo(oldRegionId, 100L, false, Long.MAX_VALUE, 0L, oldOwner));
                timePartitionManager.updateAfterFlushing(oldRegionId, 100L, 100L, 240L, false);
                oldOwnerRefHolder.set(new WeakReference<>(oldOwner));
              });
      thread.start();
      thread.join();
      WeakReference<DataRegion> oldOwnerRef = oldOwnerRefHolder.get();

      for (int i = 0; i < 100 && oldOwnerRef.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      Assume.assumeTrue("the old owner region is not garbage collected", oldOwnerRef.get() == null);

      // Partition 50 < 100 would be ordered before the collected entry if it were not swept first,
      // and live usage (200) is within the 350-byte budget.
      timePartitionManager.registerTimePartitionInfo(
          new TimePartitionInfo(liveRegionId, 50L, false, Long.MAX_VALUE, 0L, liveRegion));
      timePartitionManager.updateAfterFlushing(liveRegionId, 50L, 101L, 200L, false);

      Mockito.verify(replacementInStorageEngine, Mockito.never())
          .degradeFlushTimeMap(Mockito.anyLong());
      Mockito.verify(liveRegion, Mockito.never()).degradeFlushTimeMap(Mockito.anyLong());
      Assert.assertNull(timePartitionManager.getTimePartitionInfo(oldRegionId, 100L));
      Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(liveRegionId, 50L));
      Assert.assertEquals(
          200L, timePartitionManager.timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
    } finally {
      StorageEngine.getInstance().reset();
    }
  }

  @Test
  public void testLegacyNullDataRegionRefFallsBackToStorageEngine() {
    DataRegionId dataRegionId = new DataRegionId(1003);
    DataRegion regionInStorageEngine = Mockito.mock(DataRegion.class);
    Mockito.when(regionInStorageEngine.getDataRegionIdString()).thenReturn("1003");
    Mockito.when(regionInStorageEngine.degradeFlushTimeMap(10L)).thenReturn(true);
    StorageEngine.getInstance().setDataRegion(dataRegionId, regionInStorageEngine);
    try {
      // Uses the @TestOnly 5-arg constructor (dataRegionRef == null)
      TimePartitionInfo info10 =
          new TimePartitionInfo(dataRegionId, 10L, false, Long.MAX_VALUE, 0L);
      TimePartitionInfo info11 =
          new TimePartitionInfo(dataRegionId, 11L, false, Long.MAX_VALUE, 0L);
      Assert.assertFalse(info10.hasDataRegionRef());
      Assert.assertFalse(info10.isDataRegionCollected());
      timePartitionManager.registerTimePartitionInfo(info10);
      timePartitionManager.registerTimePartitionInfo(info11);

      timePartitionManager.updateAfterFlushing(dataRegionId, 10L, 100L, 60L, false);
      timePartitionManager.updateAfterFlushing(dataRegionId, 11L, 101L, 60L, false);

      Mockito.verify(regionInStorageEngine, Mockito.times(1)).degradeFlushTimeMap(10L);
      Mockito.verify(regionInStorageEngine, Mockito.never()).degradeFlushTimeMap(11L);
      Assert.assertNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 10L));
      Assert.assertNotNull(timePartitionManager.getTimePartitionInfo(dataRegionId, 11L));
    } finally {
      StorageEngine.getInstance().reset();
    }
  }
}
