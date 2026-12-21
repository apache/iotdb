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

package org.apache.iotdb.db.storageengine.rescon.memory;

import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionInfo;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SystemInfoTest {

  private SystemInfo systemInfo;
  private DataRegionInfo dataRegionInfo;
  private TsFileProcessor currentProcessor;
  private TsFileProcessor largerProcessor;
  private ExecutorService originalFlushSubmitter;
  private ExecutorService flushSubmitter;

  @Before
  public void setUp() throws Exception {
    systemInfo = SystemInfo.getInstance();
    systemInfo.close();
    setMemoryThreshold("memorySizeForMemtable", 1000L);
    setMemoryThreshold("FLUSH_THRESHOLD", 500.0);
    setMemoryThreshold("REJECT_THRESHOLD", 800.0);
    Field field = SystemInfo.class.getDeclaredField("flushTaskSubmitThreadPool");
    field.setAccessible(true);
    originalFlushSubmitter = (ExecutorService) field.get(systemInfo);
    flushSubmitter = mock(ExecutorService.class);
    field.set(systemInfo, flushSubmitter);

    DataRegion dataRegion = mock(DataRegion.class);
    when(dataRegion.getDatabaseName()).thenReturn("root.test");
    dataRegionInfo = new DataRegionInfo(dataRegion);
    currentProcessor = mock(TsFileProcessor.class);
    largerProcessor = mock(TsFileProcessor.class);
    mockWorkMemTable(currentProcessor);
    mockWorkMemTable(largerProcessor);
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(100L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(600L);
    dataRegionInfo.initTsFileProcessorInfo(currentProcessor);
    dataRegionInfo.initTsFileProcessorInfo(largerProcessor);
  }

  @After
  public void tearDown() throws Exception {
    setMemoryThreshold("flushTaskSubmitThreadPool", originalFlushSubmitter);
    systemInfo.close();
    systemInfo.loadWriteMemory();
  }

  // A rejected write with a smaller working memtable must flush the larger candidate first.
  @Test
  public void testRejectedWriterCannotFlushSmallerCurrentProcessor() throws Exception {
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    Assert.assertTrue(systemInfo.isRejected());
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
  }

  // A zero-cost current memtable must not outrank a non-empty candidate during rejection.
  @Test
  public void testRejectedWriterFirstTabletCannotBypassSelection() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(0L);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
  }

  // Repeated pressure reports must not submit the same already-marked memtable again.
  @Test
  public void testRepeatedReportsSubmitEachMemtableOnce() throws Exception {
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    for (int i = 0; i < 10; i++) {
      Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    }
    Assert.assertTrue(systemInfo.isRejected());
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor, times(10)).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(flushSubmitter).submit(any(Runnable.class));
  }

  // An empty first tablet must keep selecting the larger memtable without duplicate submissions.
  @Test
  public void testRepeatedReportsForFirstTabletSubmitOnce() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(0L);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    for (int i = 0; i < 10; i++) {
      Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    }
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor, times(10)).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(flushSubmitter).submit(any(Runnable.class));
  }

  // After a flush replaces the working memtable, the replacement remains eligible for selection.
  @Test
  public void testNewMemtableCanBeScheduledAfterPreviousFlush() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(700L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(100L);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);
    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));

    mockWorkMemTable(currentProcessor);
    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    verify(currentProcessor, times(2)).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(flushSubmitter, times(2)).submit(any(Runnable.class));
  }

  // A selected current memtable must stop admission before the hard write-memory limit is reached.
  @Test
  public void testMarkedCurrentProcessorCannotReachHardMemoryLimit() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(700L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(100L);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);
    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    dataRegionInfo.getWriteMemoryManager().addMemory(100);

    try {
      systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor);
      Assert.fail("Expected WriteProcessRejectException");
    } catch (WriteProcessRejectException expected) {
      Assert.assertTrue(systemInfo.isRejected());
      verify(currentProcessor, times(2)).trySelectWorkMemTableForFlush(any(IMemTable.class));
      verify(flushSubmitter).submit(any(Runnable.class));
    }
  }

  // A missing current memtable cannot bypass rejection while another candidate is flushable.
  @Test
  public void testNoCurrentMemtableCannotBypassRejection() throws Exception {
    when(currentProcessor.getWorkMemTable()).thenReturn(null);
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(0L);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    Assert.assertTrue(systemInfo.isRejected());
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
  }

  // A stale queue head must not stop selection from flushing a later eligible processor.
  @Test
  public void testNullMemtableAtQueueHeadDoesNotStopSelection() throws Exception {
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(700L);
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(600L);
    when(largerProcessor.getWorkMemTable()).thenReturn(null);
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));

    verify(largerProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(currentProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(flushSubmitter).submit(any(Runnable.class));
  }

  // Moving a memtable into the flushing category must prevent it from being counted as active.
  @Test
  public void testFlushingMemtableCostIsNotCountedTwice() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(1000L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(900L);
    IMemTable flushingMemTable = currentProcessor.getWorkMemTable();
    AtomicReference<IMemTable> currentWorkMemTable = new AtomicReference<>(flushingMemTable);
    when(currentProcessor.getWorkMemTable()).thenAnswer(invocation -> currentWorkMemTable.get());
    doAnswer(
            invocation -> {
              currentWorkMemTable.compareAndSet(invocation.getArgument(0), null);
              return null;
            })
        .when(currentProcessor)
        .clearWorkMemTableIfMatches(any(IMemTable.class));

    systemInfo.addFlushingMemTableCost(currentProcessor, flushingMemTable);
    dataRegionInfo.getWriteMemoryManager().addMemory(1900);

    try {
      Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
      verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
      verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
      verify(flushSubmitter).submit(any(Runnable.class));
    } finally {
      systemInfo.resetFlushingMemTableCost(1000L);
    }
  }

  // A stale current-memtable snapshot must be skipped while another processor remains eligible.
  @Test
  public void testStaleCurrentMemtableIsNotCountedOrSelected() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(600L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(100L);
    doReturn(null).when(currentProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
    dataRegionInfo.getWriteMemoryManager().addMemory(900);

    Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));

    verify(currentProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(flushSubmitter).submit(any(Runnable.class));
  }

  @Test
  public void testRejectionClearsAfterMemoryIsReleased() throws Exception {
    dataRegionInfo.getWriteMemoryManager().addMemory(900);
    Assert.assertFalse(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));

    dataRegionInfo.getWriteMemoryManager().releaseMemory(500);
    systemInfo.resetDatabaseStatus(dataRegionInfo);
    Assert.assertFalse(systemInfo.isRejected());
    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    verify(flushSubmitter).submit(any(Runnable.class));
  }

  @Test
  public void testCurrentProcessorCannotExceedHardMemoryLimit() throws Exception {
    when(currentProcessor.getWorkMemTableRamCost()).thenReturn(700L);
    when(largerProcessor.getWorkMemTableRamCost()).thenReturn(100L);
    dataRegionInfo.getWriteMemoryManager().addMemory(1100);

    try {
      systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor);
      Assert.fail("Expected WriteProcessRejectException");
    } catch (WriteProcessRejectException expected) {
      Assert.assertTrue(systemInfo.isRejected());
    }
  }

  // Under the normal threshold, select the largest working memtable and leave the smaller one
  // alone.
  @Test
  public void testNormalFlushStillSelectsLargestMemtable() throws Exception {
    dataRegionInfo.getWriteMemoryManager().addMemory(700);

    Assert.assertTrue(systemInfo.reportDatabaseStatus(dataRegionInfo, currentProcessor));
    Assert.assertFalse(systemInfo.isRejected());
    verify(largerProcessor).trySelectWorkMemTableForFlush(any(IMemTable.class));
    verify(currentProcessor, never()).trySelectWorkMemTableForFlush(any(IMemTable.class));
  }

  private void setMemoryThreshold(String fieldName, Object value) throws Exception {
    Field field = SystemInfo.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(systemInfo, value);
  }

  private void mockWorkMemTable(TsFileProcessor processor) {
    IMemTable memTable = mock(IMemTable.class);
    AtomicBoolean marked = new AtomicBoolean();
    when(memTable.shouldFlush()).thenAnswer(invocation -> marked.get());
    when(memTable.getTVListsRamCost()).thenAnswer(invocation -> processor.getWorkMemTableRamCost());
    when(processor.getWorkMemTable()).thenReturn(memTable);
    doAnswer(
            invocation -> {
              IMemTable expectedMemTable = invocation.getArgument(0);
              if (expectedMemTable != processor.getWorkMemTable()) {
                return null;
              }
              long memoryCost = expectedMemTable.getTVListsRamCost();
              if (memoryCost == 0) {
                return null;
              }
              if (marked.compareAndSet(false, true)) {
                return new TsFileProcessor.MemTableFlushSelection(memoryCost, true);
              }
              return new TsFileProcessor.MemTableFlushSelection(memoryCost, false);
            })
        .when(processor)
        .trySelectWorkMemTableForFlush(any(IMemTable.class));
  }
}
