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

package org.apache.iotdb.db.pipe.resource.memory;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.memory.AtomicLongMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class PipeMemoryManagerResizeTest {

  private static final long TOTAL_MEMORY_SIZE_IN_BYTES = 2000;
  private static final long TABLET_MEMORY_SIZE_IN_BYTES = 901;
  private static final long SINK_MEMORY_SIZE_IN_BYTES = 100;

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();

  private boolean originalMemoryManagementEnabled;
  private int originalAllocateMaxRetries;
  private long originalAllocateRetryIntervalInMs;
  private double originalFloatingMemoryProportion;
  private double originalTabletRejectThreshold;
  private double originalTsFileRejectThreshold;

  @Before
  public void setUp() {
    originalMemoryManagementEnabled = config.getPipeMemoryManagementEnabled();
    originalAllocateMaxRetries = config.getPipeMemoryAllocateMaxRetries();
    originalAllocateRetryIntervalInMs = config.getPipeMemoryAllocateRetryIntervalInMs();
    originalFloatingMemoryProportion = config.getPipeTotalFloatingMemoryProportion();
    originalTabletRejectThreshold =
        config.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold();
    originalTsFileRejectThreshold =
        config.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold();

    config.setPipeMemoryManagementEnabled(true);
    config.setPipeMemoryAllocateMaxRetries(1);
    config.setPipeMemoryAllocateRetryIntervalInMs(1);
    config.setPipeTotalFloatingMemoryProportion(0.5);
    config.setPipeDataStructureTabletMemoryBlockAllocationRejectThreshold(0.3);
    config.setPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold(0.3);
  }

  @After
  public void tearDown() {
    config.setPipeMemoryManagementEnabled(originalMemoryManagementEnabled);
    config.setPipeMemoryAllocateMaxRetries(originalAllocateMaxRetries);
    config.setPipeMemoryAllocateRetryIntervalInMs(originalAllocateRetryIntervalInMs);
    config.setPipeTotalFloatingMemoryProportion(originalFloatingMemoryProportion);
    config.setPipeDataStructureTabletMemoryBlockAllocationRejectThreshold(
        originalTabletRejectThreshold);
    config.setPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold(
        originalTsFileRejectThreshold);
  }

  @Test
  public void testTabletResizeCannotCrossTabletHardLimit() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeTabletMemoryBlock tablet = manager.forceAllocateForTabletWithRetry("tablet", 0);

    try {
      Assert.assertThrows(
          PipeRuntimeOutOfMemoryCriticalException.class,
          () -> manager.forceResize(tablet, TABLET_MEMORY_SIZE_IN_BYTES));
      Assert.assertEquals(0, tablet.getMemoryUsageInBytes());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
    } finally {
      manager.release(tablet);
    }
  }

  @Test
  public void testTsFileParserAllocationAndResizeShareProtectedCombinedLimit() {
    final AtomicLong floatingMemoryUsageInBytes = new AtomicLong(0);
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            floatingMemoryUsageInBytes::get);
    final PipeTsFileParserMemoryBlock parser =
        manager.forceAllocateForTsFileParserWithRetry("parser", 1000, "test");

    try {
      Assert.assertTrue(manager.tryResize(parser, 1100));
      Assert.assertFalse(manager.tryResize(parser, 1140));
      Assert.assertEquals(1100, parser.getMemoryUsageInBytes());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
      Assert.assertEquals(1100, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(1100, manager.getUsedMemorySizeInBytes());

      final PipeRuntimeOutOfMemoryCriticalException allocationException =
          Assert.assertThrows(
              PipeRuntimeOutOfMemoryCriticalException.class,
              () -> manager.forceAllocateForTsFileParserWithRetry("parser-2", 40, "test"));
      Assert.assertTrue(
          allocationException.getMessage(),
          allocationException.getMessage().contains("usedTsFiles=1100 bytes"));
      Assert.assertTrue(
          allocationException.getMessage(),
          allocationException.getMessage().contains("tabletLimit=900 bytes"));
      Assert.assertTrue(
          allocationException.getMessage().contains("tabletAndTsFileLimit=1200 bytes"));
      Assert.assertTrue(
          allocationException.getMessage().contains("protectedParserLimit=1140 bytes"));
      Assert.assertEquals(2, manager.getPipeMemoryBlockInfoList().size());

      // Parser working memory must not consume the tablet-only quota: the generated tablet
      // still needs to be retained and sent while the parser owns its decoded pages/chunks.
      final PipeTabletMemoryBlock output = manager.forceAllocateForTabletWithRetry("output", 50);
      try {
        Assert.assertTrue(manager.tryResize(output, 90));
        Assert.assertEquals(90, manager.getUsedMemorySizeInBytesOfTablets());
        Assert.assertEquals(1100, manager.getUsedMemorySizeInBytesOfTsFiles());
      } finally {
        manager.release(output);
      }
    } finally {
      manager.release(parser);
    }

    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testZeroSizedTsFileParserCanGrowBeyondTabletLimitAndRelease() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            () -> 0);
    final PipeMemoryBlock event = manager.forceAllocate("event", 0);
    final PipeTsFileParserMemoryBlock parser =
        manager.forceAllocateForTsFileParserWithRetry("parser", 0, "test", event);
    try {
      Assert.assertTrue(manager.tryResize(parser, 1000));
      Assert.assertEquals(1000, event.getMemoryUsageInBytes());
      Assert.assertEquals(1000, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(1000, manager.getUsedMemorySizeInBytes());

      Assert.assertTrue(manager.tryResize(parser, 100));
      Assert.assertEquals(100, event.getMemoryUsageInBytes());
      Assert.assertEquals(100, manager.getUsedMemorySizeInBytesOfTsFiles());
      manager.release(event);
      Assert.assertTrue(parser.isReleased());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
    } finally {
      manager.release(event);
    }
  }

  @Test
  public void testTsFileParserSharesQuotaWithTabletsAndTsFilesAndHonorsGlobalLimit() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            () -> 0);
    final PipeTabletMemoryBlock tablet = manager.forceAllocateForTabletWithRetry("tablet", 200);
    final PipeTsFileMemoryBlock tsFile = manager.forceAllocateForTsFileWithRetry("tsFile", 500);
    final PipeTsFileParserMemoryBlock parser =
        manager.forceAllocateForTsFileParserWithRetry("parser", 400, "test");
    final PipeMemoryBlock sink = manager.forceAllocate("sink", 900);
    try {
      Assert.assertFalse(manager.tryResize(parser, 440));
      Assert.assertFalse(manager.tryResize(parser, 401));
      Assert.assertEquals(200, manager.getUsedMemorySizeInBytesOfTablets());
      Assert.assertEquals(900, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(2000, manager.getUsedMemorySizeInBytes());

      manager.release(sink);
      Assert.assertTrue(manager.tryResize(parser, 439));
      Assert.assertFalse(manager.tryResize(parser, 440));
      Assert.assertEquals(200, manager.getUsedMemorySizeInBytesOfTablets());
      Assert.assertEquals(939, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(1139, manager.getUsedMemorySizeInBytes());
    } finally {
      manager.release(tablet);
      manager.release(tsFile);
      manager.release(parser);
      manager.release(sink);
    }
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTsFiles());
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testConcurrentTsFileParserAllocationsCannotOvershootQuota() throws Exception {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            () -> 0);
    final ExecutorService executor = Executors.newFixedThreadPool(4);
    final CountDownLatch start = new CountDownLatch(1);
    final List<Future<PipeTsFileParserMemoryBlock>> futures = new ArrayList<>();
    final List<PipeTsFileParserMemoryBlock> allocated = new ArrayList<>();
    try {
      for (int i = 0; i < 20; i++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  try {
                    return manager.forceAllocateForTsFileParserWithRetry("parser", 300, "test");
                  } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
                    return null;
                  }
                }));
      }
      start.countDown();
      for (final Future<PipeTsFileParserMemoryBlock> future : futures) {
        final PipeTsFileParserMemoryBlock block = future.get(10, TimeUnit.SECONDS);
        if (block != null) {
          allocated.add(block);
        }
      }
      Assert.assertEquals(3, allocated.size());
      Assert.assertEquals(900, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
      Assert.assertEquals(900, manager.getUsedMemorySizeInBytesOfTsFiles());
      Assert.assertEquals(4, manager.getPipeMemoryBlockInfoList().size());
    } finally {
      executor.shutdownNow();
      allocated.forEach(manager::release);
    }
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTsFiles());
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytesOfTablets());
  }

  @Test
  public void testTabletResizeLeavesMemoryForSinkForwardProgress() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeTabletMemoryBlock retainedTablet =
        manager.forceAllocateForTabletWithRetry("retainedTablet", TABLET_MEMORY_SIZE_IN_BYTES);
    final PipeTabletMemoryBlock pendingTablet =
        manager.forceAllocateForTabletWithRetry("pendingTablet", 0);
    final PipeMemoryBlock sinkBatch = manager.forceAllocate("sinkBatch", 0);

    try {
      Assert.assertThrows(
          PipeRuntimeOutOfMemoryCriticalException.class,
          () -> manager.forceResize(pendingTablet, 1));
      Assert.assertEquals(TABLET_MEMORY_SIZE_IN_BYTES, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(TABLET_MEMORY_SIZE_IN_BYTES, manager.getUsedMemorySizeInBytesOfTablets());

      manager.forceResize(sinkBatch, SINK_MEMORY_SIZE_IN_BYTES);
      Assert.assertEquals(
          TABLET_MEMORY_SIZE_IN_BYTES + SINK_MEMORY_SIZE_IN_BYTES,
          manager.getUsedMemorySizeInBytes());

      manager.release(retainedTablet);
      manager.forceResize(pendingTablet, 1);
      Assert.assertEquals(1, manager.getUsedMemorySizeInBytesOfTablets());
    } finally {
      manager.release(retainedTablet);
      manager.release(pendingTablet);
      manager.release(sinkBatch);
    }

    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testTryResizeRejectsImmediatelyWithoutChangingAccounting() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeTabletMemoryBlock retainedTablet =
        manager.forceAllocateForTabletWithRetry(TABLET_MEMORY_SIZE_IN_BYTES);
    final PipeTabletMemoryBlock pendingTablet = manager.forceAllocateForTabletWithRetry(0);

    try {
      Assert.assertFalse(manager.tryResize(pendingTablet, 1));
      Assert.assertEquals(0, pendingTablet.getMemoryUsageInBytes());
      Assert.assertEquals(TABLET_MEMORY_SIZE_IN_BYTES, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(TABLET_MEMORY_SIZE_IN_BYTES, manager.getUsedMemorySizeInBytesOfTablets());

      manager.release(retainedTablet);
      Assert.assertTrue(manager.tryResize(pendingTablet, 1));
      Assert.assertEquals(1, pendingTablet.getMemoryUsageInBytes());
      Assert.assertEquals(1, manager.getUsedMemorySizeInBytesOfTablets());
    } finally {
      manager.release(retainedTablet);
      manager.release(pendingTablet);
    }

    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testTryResizeRejectsNegativeTargetWithoutChangingAccounting() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeTabletMemoryBlock tablet = manager.forceAllocateForTabletWithRetry(10);

    try {
      Assert.assertFalse(manager.tryResize(tablet, -1));
      Assert.assertEquals(10, tablet.getMemoryUsageInBytes());
      Assert.assertEquals(10, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(10, manager.getUsedMemorySizeInBytesOfTablets());
    } finally {
      manager.release(tablet);
    }

    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testFloatingAndNonFloatingMemoryShareTheSamePool() {
    final AtomicLong floatingMemoryUsageInBytes = new AtomicLong(0);
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            floatingMemoryUsageInBytes::get);

    Assert.assertEquals(TOTAL_MEMORY_SIZE_IN_BYTES, manager.getTotalNonFloatingMemorySizeInBytes());
    Assert.assertEquals(
        TOTAL_MEMORY_SIZE_IN_BYTES / 2, manager.getTotalFloatingMemorySizeInBytes());

    final PipeTsFileMemoryBlock nonFloatingMemory =
        manager.forceAllocateForTsFileWithRetry("tsFile", 1200);
    try {
      // Non-floating memory can borrow the unused half that was previously reserved for InsertNode
      // queues. Its usage also reduces the current floating-memory limit symmetrically.
      Assert.assertEquals(1200, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(800, manager.getTotalFloatingMemorySizeInBytes());

      floatingMemoryUsageInBytes.set(500);
      Assert.assertEquals(1500, manager.getTotalNonFloatingMemorySizeInBytes());
      Assert.assertEquals(300, manager.getFreeMemorySizeInBytes());

      Assert.assertThrows(
          PipeRuntimeOutOfMemoryCriticalException.class,
          () -> manager.forceAllocate("normal", 301));
    } finally {
      manager.release(nonFloatingMemory);
    }
  }

  @Test
  public void testMemoryBlockInfoIncludesNamesAndSeparatesFloatingMemory() {
    final AtomicLong floatingMemoryUsageInBytes = new AtomicLong(0);
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerResizeTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            floatingMemoryUsageInBytes::get);
    final PipeMemoryBlock normalMemory = manager.forceAllocate("normal", 100);
    final PipeMemoryBlock zeroSizedMemory = manager.forceAllocate("zero", 0);

    try {
      floatingMemoryUsageInBytes.set(250);
      final List<PipeMemoryManager.PipeMemoryBlockInfo> memoryBlockInfoList =
          manager.getPipeMemoryBlockInfoList();

      Assert.assertEquals(3, memoryBlockInfoList.size());
      Assert.assertEquals("FloatingMemory", memoryBlockInfoList.get(0).getName());
      Assert.assertEquals(250, memoryBlockInfoList.get(0).getMemoryUsageInBytes());
      Assert.assertEquals("normal", memoryBlockInfoList.get(1).getName());
      Assert.assertEquals(100, memoryBlockInfoList.get(1).getMemoryUsageInBytes());
      Assert.assertEquals("zero", memoryBlockInfoList.get(2).getName());
      Assert.assertEquals(0, memoryBlockInfoList.get(2).getMemoryUsageInBytes());
      Assert.assertEquals(100, manager.getUsedMemorySizeInBytes());

      manager.forceResize(normalMemory, 0);
      final List<PipeMemoryManager.PipeMemoryBlockInfo> memoryBlockInfoListAfterResize =
          manager.getPipeMemoryBlockInfoList();
      Assert.assertEquals(3, memoryBlockInfoListAfterResize.size());
      Assert.assertEquals("normal", memoryBlockInfoListAfterResize.get(1).getName());
      Assert.assertEquals(0, memoryBlockInfoListAfterResize.get(1).getMemoryUsageInBytes());
      Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
    } finally {
      manager.release(normalMemory);
      manager.release(zeroSizedMemory);
    }

    final List<PipeMemoryManager.PipeMemoryBlockInfo> memoryBlockInfoListAfterRelease =
        manager.getPipeMemoryBlockInfoList();
    Assert.assertEquals(1, memoryBlockInfoListAfterRelease.size());
    Assert.assertEquals("FloatingMemory", memoryBlockInfoListAfterRelease.get(0).getName());
    Assert.assertEquals(250, memoryBlockInfoListAfterRelease.get(0).getMemoryUsageInBytes());
  }

  @Test
  public void testMemoryHoldingEventCountsIgnoreChildBlocksAndEmptyEvents() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerEventCountTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeHeartbeatEvent firstHeartbeatEvent = new PipeHeartbeatEvent(1, false);
    final PipeHeartbeatEvent secondHeartbeatEvent = new PipeHeartbeatEvent(1, false);
    final PipeMemoryBlock firstHeartbeatBlock =
        manager.forceAllocate(
            "firstHeartbeat", 0, PipeMemoryBlockCategory.EVENT, firstHeartbeatEvent, null);
    final PipeMemoryBlock secondHeartbeatBlock =
        manager.forceAllocate(
            "secondHeartbeat", 200, PipeMemoryBlockCategory.EVENT, secondHeartbeatEvent, null);
    final PipeMemoryBlock deleteEventBlock =
        manager.forceAllocate(
            "deleteEvent", 0, PipeMemoryBlockCategory.EVENT, new PipeDeleteDataNodeEvent(), null);
    manager.forceAllocate("heartbeatChild", 100, firstHeartbeatBlock, firstHeartbeatEvent);

    try {
      Assert.assertEquals(Map.of("PipeHeartbeatEvent", 2), manager.getMemoryHoldingEventCounts());

      manager.release(firstHeartbeatBlock);

      Assert.assertEquals(Map.of("PipeHeartbeatEvent", 1), manager.getMemoryHoldingEventCounts());
    } finally {
      manager.release(firstHeartbeatBlock);
      manager.release(secondHeartbeatBlock);
      manager.release(deleteEventBlock);
    }
  }

  @Test
  public void testFixedModelBlockReportsCapacitySeparatelyFromPeak() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerFixedBlockTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeModelFixedMemoryBlock fixedBlock =
        manager.forceAllocateForModelFixedMemoryBlock("fixed", 100, PipeMemoryBlockType.BATCH);

    try {
      final PipeMemoryManager.PipeMemoryBlockInfo fixedInfo =
          manager.getPipeMemoryBlockInfoList().stream()
              .filter(info -> "fixed".equals(info.getName()))
              .findFirst()
              .orElseThrow();
      Assert.assertEquals(100, fixedInfo.getMemoryUsageInBytes());
      Assert.assertEquals(100, fixedInfo.getPeakMemorySizeInBytes());
      Assert.assertEquals(100, fixedInfo.getMaxMemorySizeInBytes());
    } finally {
      manager.release(fixedBlock);
    }
  }

  @Test
  public void testHierarchicalAccountingMetadataAndCascadeRelease() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerHierarchyTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final long allocationStart = System.currentTimeMillis();
    final PipeMemoryBlock eventBlock =
        manager.forceAllocate("event", 0, PipeMemoryBlockCategory.EVENT, "event-assigner", null);
    final PipeMemoryBlock parserBlock =
        manager.forceAllocate(
            "parser", 100, PipeMemoryBlockCategory.PARSER, "parser-assigner", eventBlock);

    try {
      Assert.assertNotEquals(eventBlock.getBlockId(), parserBlock.getBlockId());
      Assert.assertEquals(PipeMemoryBlockCategory.EVENT, eventBlock.getCategory());
      Assert.assertEquals(PipeMemoryBlockCategory.PARSER, parserBlock.getCategory());
      Assert.assertEquals(0, eventBlock.getHierarchyLevel());
      Assert.assertEquals(1, parserBlock.getHierarchyLevel());
      Assert.assertEquals(eventBlock.getBlockId(), parserBlock.getParentBlockId().longValue());
      Assert.assertEquals("event-assigner", eventBlock.getAssigner());
      Assert.assertEquals("parser-assigner", parserBlock.getAssigner());
      Assert.assertTrue(eventBlock.getAllocationTimeInMillis() >= allocationStart);
      Assert.assertTrue(parserBlock.getAllocationTimeInMillis() >= allocationStart);

      // A child reserves the global pool once, while both rows expose the aggregate usage.
      Assert.assertEquals(100, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(100, eventBlock.getMemoryUsageInBytes());
      Assert.assertEquals(100, parserBlock.getMemoryUsageInBytes());
      Assert.assertEquals(100, eventBlock.getAccountedMemoryUsageInBytes());
      Assert.assertEquals(0, parserBlock.getAccountedMemoryUsageInBytes());
      Assert.assertEquals(100, eventBlock.getPeakMemorySizeInBytes());
      Assert.assertEquals(100, parserBlock.getPeakMemorySizeInBytes());
      Assert.assertEquals(-1, eventBlock.getMaxMemorySizeInBytes());
      Assert.assertEquals(-1, parserBlock.getMaxMemorySizeInBytes());

      manager.forceResize(parserBlock, 160);
      manager.forceResize(parserBlock, 40);
      Assert.assertEquals(40, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(40, eventBlock.getMemoryUsageInBytes());
      Assert.assertEquals(40, parserBlock.getMemoryUsageInBytes());
      Assert.assertEquals(160, eventBlock.getPeakMemorySizeInBytes());
      Assert.assertEquals(160, parserBlock.getPeakMemorySizeInBytes());

      // A parent resize cannot release bytes still owned by a live child.
      manager.forceResize(eventBlock, 0);
      Assert.assertEquals(40, manager.getUsedMemorySizeInBytes());
      Assert.assertEquals(40, eventBlock.getMemoryUsageInBytes());

      final Optional<PipeMemoryManager.PipeMemoryBlockInfo> parserInfo =
          manager.getPipeMemoryBlockInfoList().stream()
              .filter(info -> info.getBlockId() == parserBlock.getBlockId())
              .findFirst();
      Assert.assertTrue(parserInfo.isPresent());
      Assert.assertEquals("PARSER", parserInfo.get().getCategory());
      Assert.assertEquals(eventBlock.getBlockId(), parserInfo.get().getParentBlockId().longValue());
      Assert.assertEquals(0, parserInfo.get().getAccountedMemoryUsageInBytes());
    } finally {
      // Closing the aggregate must recursively release all descendants and the global reservation.
      manager.release(eventBlock);
      parserBlock.close();
    }

    Assert.assertTrue(eventBlock.isReleased());
    Assert.assertTrue(parserBlock.isReleased());
    Assert.assertEquals(0, manager.getUsedMemorySizeInBytes());
    Assert.assertEquals(1, manager.getPipeMemoryBlockInfoList().size());
  }

  @Test
  public void testAssignerSnapshotIsBoundedAndFloatingPeakIsRetained() {
    final AtomicLong floatingMemoryUsageInBytes = new AtomicLong(0);
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerMetadataTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC),
            floatingMemoryUsageInBytes::get);
    final PipeMemoryBlock block = manager.forceAllocate("metadata", 0);
    final String longAssigner = "x".repeat(4096);

    try {
      block.setAssigner(longAssigner);
      Assert.assertEquals(2048, block.getAssigner().length());

      floatingMemoryUsageInBytes.set(300);
      PipeMemoryManager.PipeMemoryBlockInfo floatingInfo =
          manager.getPipeMemoryBlockInfoList().stream()
              .filter(info -> PipeMemoryManager.FLOATING_MEMORY_BLOCK_NAME.equals(info.getName()))
              .findFirst()
              .orElseThrow();
      Assert.assertEquals(0, floatingInfo.getBlockId());
      Assert.assertEquals("FLOATING", floatingInfo.getCategory());
      Assert.assertEquals(300, floatingInfo.getMemoryUsageInBytes());
      Assert.assertEquals(300, floatingInfo.getPeakMemorySizeInBytes());
      Assert.assertEquals(-1, floatingInfo.getMaxMemorySizeInBytes());
      Assert.assertTrue(floatingInfo.getAllocationTime() > 0);
      Assert.assertEquals("PipeMemoryManager", floatingInfo.getAssigner());

      floatingMemoryUsageInBytes.set(10);
      floatingInfo =
          manager.getPipeMemoryBlockInfoList().stream()
              .filter(info -> PipeMemoryManager.FLOATING_MEMORY_BLOCK_NAME.equals(info.getName()))
              .findFirst()
              .orElseThrow();
      Assert.assertEquals(10, floatingInfo.getMemoryUsageInBytes());
      Assert.assertEquals(300, floatingInfo.getPeakMemorySizeInBytes());
      Assert.assertEquals(-1, floatingInfo.getMaxMemorySizeInBytes());
    } finally {
      block.close();
    }
  }

  @Test
  public void testEnrichedEventAssignerDoesNotBuildCoreReportMessage() {
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryManagerAssignerTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final EnrichedEvent event =
        Mockito.mock(
            EnrichedEvent.class,
            invocation -> {
              if ("coreReportMessage".equals(invocation.getMethod().getName())) {
                throw new AssertionError("coreReportMessage must not be called");
              }
              return Mockito.RETURNS_DEFAULTS.answer(invocation);
            });
    final PipeMemoryBlock block =
        manager.forceAllocate("metadata", 0, PipeMemoryBlockCategory.EVENT, event, null);

    try {
      block.setAssigner(event);
      Mockito.verify(event, Mockito.never()).coreReportMessage();
      Assert.assertTrue(block.getAssigner().contains(event.getClass().getSimpleName()));
    } finally {
      block.close();
    }
  }

  @Test
  public void testPipeOwnershipAndInheritance() throws Exception {
    final Field keeperField = PipeTaskAgent.class.getDeclaredField("pipeMetaKeeper");
    keeperField.setAccessible(true);
    final PipeMetaKeeper keeper = (PipeMetaKeeper) keeperField.get(PipeDataNodeAgent.task());
    final String pipeName = "memory_ownership_test";
    final PipeStaticMeta treeMeta =
        new PipeStaticMeta(pipeName, 1, new HashMap<>(), new HashMap<>(), new HashMap<>());
    final PipeStaticMeta tableMeta =
        new PipeStaticMeta(
            pipeName,
            2,
            new HashMap<>(Map.of(SystemConstant.SQL_DIALECT_KEY, "table")),
            new HashMap<>(),
            new HashMap<>());
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock(
                "PipeMemoryOwnershipTest",
                null,
                TOTAL_MEMORY_SIZE_IN_BYTES,
                MemoryBlockType.DYNAMIC));
    final PipeMemoryBlock treeBlock =
        manager.forceAllocate("treeCache", 0).setPipeOwner(pipeName, 1);
    final PipeMemoryBlock tableBlock = manager.forceAllocate("tableEvent", 0);
    final PipeMemoryBlock child =
        manager.forceAllocate("parser", 10, PipeMemoryBlockCategory.PARSER, "parser", tableBlock);
    final PipeMemoryBlock unowned = manager.forceAllocate("sharedCache", 0);
    try {
      // Resources may be allocated before the task metadata is registered.
      keeper.addPipeMeta(
          PipeMeta.deserialize4TaskAgent(
              new PipeMeta(treeMeta, new PipeRuntimeMeta()).serialize()));
      keeper.addPipeMeta(
          PipeMeta.deserialize4TaskAgent(
              new PipeMeta(tableMeta, new PipeRuntimeMeta()).serialize()));
      final EnrichedEvent event =
          new PipeHeartbeatEvent(
              pipeName,
              2,
              null,
              1,
              0,
              false,
              false,
              Long.MIN_VALUE,
              Long.MIN_VALUE,
              Long.MIN_VALUE);
      tableBlock.setAssigner(event);
      Assert.assertEquals("table", tableBlock.getPipeOwner().getPipeModel());

      final Map<String, PipeMemoryManager.PipeMemoryBlockInfo> infos =
          manager.getPipeMemoryBlockInfoList().stream()
              .collect(
                  Collectors.toMap(PipeMemoryManager.PipeMemoryBlockInfo::getName, info -> info));
      Assert.assertEquals(pipeName, infos.get("treeCache").getPipeName());
      Assert.assertEquals("tree", infos.get("treeCache").getPipeModel());
      Assert.assertEquals(pipeName, infos.get("tableEvent").getPipeName());
      Assert.assertEquals("table", infos.get("tableEvent").getPipeModel());
      Assert.assertEquals(pipeName, infos.get("parser").getPipeName());
      Assert.assertEquals("table", infos.get("parser").getPipeModel());
      Assert.assertNull(infos.get("sharedCache").getPipeName());
      Assert.assertNull(infos.get("sharedCache").getPipeModel());
      Assert.assertNull(infos.get(PipeMemoryManager.FLOATING_MEMORY_BLOCK_NAME).getPipeName());
      Assert.assertNull(infos.get(PipeMemoryManager.FLOATING_MEMORY_BLOCK_NAME).getPipeModel());

      keeper.removePipeMeta(treeMeta);
      keeper.removePipeMeta(tableMeta);
      Assert.assertEquals("tree", treeBlock.getPipeOwner().getPipeModel());
      Assert.assertEquals("table", child.getPipeOwner().getPipeModel());
    } finally {
      keeper.removePipeMeta(treeMeta);
      keeper.removePipeMeta(tableMeta);
      treeBlock.close();
      tableBlock.close();
      child.close();
      unowned.close();
    }
  }
}
