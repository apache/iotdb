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
import org.apache.iotdb.commons.memory.AtomicLongMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager.TsFileParserMemoryReservation;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class PipeMemoryManagerTest {

  private final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
  private final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
  private final List<Reservation> reservations = new ArrayList<>();
  private int originalGlobalLimit;
  private int originalPerPipeRegionLimit;
  private long originalParserMemoryInBytes;
  private int originalMemoryAllocateMaxRetries;
  private long originalMemoryAllocateRetryIntervalInMs;

  @Before
  public void setUp() {
    originalGlobalLimit = commonConfig.getPipeTsFileParserInFlightMaxNum();
    originalPerPipeRegionLimit = commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion();
    originalParserMemoryInBytes = commonConfig.getPipeTsFileParserMemory();
    originalMemoryAllocateMaxRetries = commonConfig.getPipeMemoryAllocateMaxRetries();
    originalMemoryAllocateRetryIntervalInMs = commonConfig.getPipeMemoryAllocateRetryIntervalInMs();
    commonConfig.setPipeTsFileParserMemory(1);
    commonConfig.setPipeMemoryAllocateMaxRetries(200);
    commonConfig.setPipeMemoryAllocateRetryIntervalInMs(10);
  }

  @After
  public void tearDown() {
    for (final Reservation reservation : reservations) {
      memoryManager.cancelTsFileParserMemoryReservation(
          reservation.pipeName,
          reservation.creationTime,
          reservation.dataRegionId,
          reservation.key);
      if (reservation.acquired) {
        memoryManager.releaseTsFileParserMemory(
            reservation.pipeName, reservation.creationTime, reservation.dataRegionId);
      }
    }
    commonConfig.setPipeTsFileParserInFlightMaxNum(originalGlobalLimit);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(originalPerPipeRegionLimit);
    commonConfig.setPipeTsFileParserMemory(originalParserMemoryInBytes);
    commonConfig.setPipeMemoryAllocateMaxRetries(originalMemoryAllocateMaxRetries);
    commonConfig.setPipeMemoryAllocateRetryIntervalInMs(originalMemoryAllocateRetryIntervalInMs);
  }

  @Test
  public void testRecentAllocationBytesPrioritizeTheLessServedPipe() throws Exception {
    final PipeMemoryManager manager = createSmallTestMemoryManager(100);
    final PipeMemoryBlock blocker = manager.forceAllocate("blocker", 100);
    final PipeMemoryBlock historicalFirst = manager.forceAllocate("historical-first", 0);
    final PipeMemoryBlock historicalSecond = manager.forceAllocate("historical-second", 0);
    final PipeMemoryBlock realtime = manager.forceAllocate("realtime", 0);
    historicalFirst.setPipeOwner("historical", 1);
    historicalSecond.setPipeOwner("historical", 1);
    realtime.setPipeOwner("realtime", 2);

    final List<String> acquisitionOrder = Collections.synchronizedList(new ArrayList<>());
    final ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      final Future<?> historicalFirstFuture =
          executor.submit(
              () -> {
                manager.forceResize(historicalFirst, 10);
                acquisitionOrder.add("historical");
              });
      awaitWaitingMemoryAllocationCount(manager, 1);
      final Future<?> historicalSecondFuture =
          executor.submit(
              () -> {
                manager.forceResize(historicalSecond, 10);
                acquisitionOrder.add("historical");
              });
      awaitWaitingMemoryAllocationCount(manager, 2);
      final Future<?> realtimeFuture =
          executor.submit(
              () -> {
                manager.forceResize(realtime, 10);
                acquisitionOrder.add("realtime");
              });
      awaitWaitingMemoryAllocationCount(manager, 3);
      manager.forceResize(blocker, 90);

      historicalFirstFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(List.of("historical"), new ArrayList<>(acquisitionOrder));
      historicalFirst.close();

      realtimeFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(List.of("historical", "realtime"), new ArrayList<>(acquisitionOrder));
      realtime.close();

      historicalSecondFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(
          List.of("historical", "realtime", "historical"), new ArrayList<>(acquisitionOrder));
      Assert.assertEquals(0, manager.getWaitingMemoryAllocationCount());
    } finally {
      blocker.close();
      historicalFirst.close();
      historicalSecond.close();
      realtime.close();
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testStoppedPipeRequestDoesNotBlockOtherAllocations() throws Exception {
    final PipeMemoryManager manager = createSmallTestMemoryManager(100);
    final PipeMemoryBlock blocker = manager.forceAllocate("blocker", 100);
    final PipeMemoryBlock stoppedPipe = manager.forceAllocate("stopped-pipe", 0);
    final PipeMemoryBlock activePipe = manager.forceAllocate("active-pipe", 0);
    stoppedPipe.setPipeOwner("stopped", 1);
    activePipe.setPipeOwner("active", 2);

    final CountDownLatch started = new CountDownLatch(2);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> stoppedFuture =
          executor.submit(
              () -> {
                started.countDown();
                manager.forceResize(stoppedPipe, 10);
              });
      final Future<?> activeFuture =
          executor.submit(
              () -> {
                started.countDown();
                manager.forceResize(activePipe, 10);
              });

      Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
      awaitWaitingMemoryAllocationCount(manager, 2);
      manager.cancelPendingMemoryAllocations("stopped", 1);

      assertFutureCancelled(stoppedFuture);
      Assert.assertEquals(1, manager.getWaitingMemoryAllocationCount());
      manager.forceResize(blocker, 90);
      activeFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(10, activePipe.getMemoryUsageInBytes());
      Assert.assertEquals(0, manager.getWaitingMemoryAllocationCount());
    } finally {
      manager.resumeMemoryAllocations("stopped", 1);
      blocker.close();
      stoppedPipe.close();
      activePipe.close();
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testClosingQueuedBlockRemovesItsAllocationRequest() throws Exception {
    final PipeMemoryManager manager = createSmallTestMemoryManager(100);
    final PipeMemoryBlock blocker = manager.forceAllocate("blocker", 100);
    final PipeMemoryBlock droppedPipeBlock = manager.forceAllocate("dropped-pipe", 0);
    final PipeMemoryBlock activePipe = manager.forceAllocate("active-pipe", 0);
    droppedPipeBlock.setPipeOwner("dropped", 1);
    activePipe.setPipeOwner("active", 2);

    final CountDownLatch started = new CountDownLatch(2);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> droppedFuture =
          executor.submit(
              () -> {
                started.countDown();
                manager.forceResize(droppedPipeBlock, 10);
              });
      final Future<?> activeFuture =
          executor.submit(
              () -> {
                started.countDown();
                manager.forceResize(activePipe, 10);
              });

      Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
      awaitWaitingMemoryAllocationCount(manager, 2);
      droppedPipeBlock.close();

      assertFutureCancelled(droppedFuture);
      Assert.assertEquals(1, manager.getWaitingMemoryAllocationCount());
      manager.forceResize(blocker, 90);
      activeFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(10, activePipe.getMemoryUsageInBytes());
      Assert.assertEquals(0, manager.getWaitingMemoryAllocationCount());
    } finally {
      blocker.close();
      droppedPipeBlock.close();
      activePipe.close();
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  private static PipeMemoryManager createSmallTestMemoryManager(final long capacity) {
    return new PipeMemoryManager(
        new AtomicLongMemoryBlock("test", null, capacity, MemoryBlockType.DYNAMIC), () -> 0);
  }

  private static void awaitWaitingMemoryAllocationCount(
      final PipeMemoryManager manager, final int expected) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (manager.getWaitingMemoryAllocationCount() != expected && System.nanoTime() < deadline) {
      Thread.sleep(1);
    }
    Assert.assertEquals(expected, manager.getWaitingMemoryAllocationCount());
  }

  private static void assertFutureCancelled(final Future<?> future) throws Exception {
    try {
      future.get(5, TimeUnit.SECONDS);
      Assert.fail("Expected the pending memory allocation to be cancelled");
    } catch (final ExecutionException e) {
      Assert.assertTrue(e.getCause() instanceof CancellationException);
    }
  }

  @Test
  public void testAdmissionNotificationOnlyWakesEligibleWaitingPipe() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final Reservation blocker = new Reservation("blocker", 0);
    final Reservation pipeA = new Reservation("pipeA", 1);
    final Reservation pipeB = new Reservation("pipeB", 2);
    final AtomicInteger pipeAWakeUps = new AtomicInteger();
    final AtomicInteger pipeBWakeUps = new AtomicInteger();
    pipeA.key.setWakeUpCallback(pipeAWakeUps::incrementAndGet);
    pipeB.key.setWakeUpCallback(pipeBWakeUps::incrementAndGet);
    Assert.assertTrue(tryAcquire(blocker));
    Assert.assertFalse(tryAcquire(pipeA));
    Assert.assertFalse(tryAcquire(pipeB));
    Assert.assertEquals(2, memoryManager.getWaitingTsFileParserCount());
    Assert.assertEquals(0, pipeAWakeUps.get());
    Assert.assertEquals(0, pipeBWakeUps.get());

    release(blocker);
    Assert.assertEquals(1, pipeAWakeUps.get());
    Assert.assertEquals(0, pipeBWakeUps.get());
    Assert.assertTrue(tryAcquire(pipeA));
    Assert.assertEquals(1, memoryManager.getWaitingTsFileParserCount());
    release(pipeA);
    Assert.assertEquals(1, pipeBWakeUps.get());
    Assert.assertTrue(tryAcquire(pipeB));
    Assert.assertEquals(0, memoryManager.getWaitingTsFileParserCount());
  }

  @Test
  public void testFreeSlotsAreAvailableWithoutWaitingForTheFirstWorker() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(4);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final List<Reservation> blockers = new ArrayList<>();
    final List<Reservation> waiting = new ArrayList<>();
    final AtomicInteger[] wakeUps = new AtomicInteger[100];
    for (int i = 0; i < 4; i++) {
      final Reservation blocker = new Reservation("blocker" + i, 0);
      blockers.add(blocker);
      Assert.assertTrue(tryAcquire(blocker));
    }
    for (int i = 0; i < 100; i++) {
      final Reservation request = new Reservation("waiting" + i, 0);
      waiting.add(request);
      wakeUps[i] = new AtomicInteger();
      request.key.setWakeUpCallback(wakeUps[i]::incrementAndGet);
      Assert.assertFalse(tryAcquire(request));
    }
    blockers.forEach(this::release);
    memoryManager.notifyNextTsFileParserMemoryReservation();
    for (int i = 0; i < 100; i++) {
      Assert.assertEquals(i < 4 ? 1 : 0, wakeUps[i].get());
    }

    // The first worker is still busy. Other eligible workers can fill three slots, but must leave
    // the remaining slot for the oldest request instead of allowing a fifth pipe to overtake it.
    Assert.assertFalse(tryAcquire(waiting.get(4)));
    Assert.assertTrue(tryAcquire(waiting.get(3)));
    Assert.assertTrue(tryAcquire(waiting.get(2)));
    Assert.assertTrue(tryAcquire(waiting.get(1)));
    Assert.assertEquals(3, memoryManager.getReservedTsFileParserCount());
    Assert.assertFalse(tryAcquire(waiting.get(4)));
    Assert.assertTrue(tryAcquire(waiting.get(0)));
    Assert.assertEquals(4, memoryManager.getReservedTsFileParserCount());
    Assert.assertEquals(96, memoryManager.getWaitingTsFileParserCount());
  }

  @Test
  public void testReleasingParserOnlyFreesItsOwnWorker() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(4);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(2);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation firstWorker = new Reservation("pipe", 0);
    final Reservation secondWorker = new Reservation("pipe", 0);
    final Reservation waitingOnFirstWorker = new Reservation("otherPipe", 1);
    final Reservation waitingOnSecondWorker = new Reservation("otherPipe", 2);
    final Runnable firstWakeUp = new AtomicInteger()::incrementAndGet;
    final Runnable secondWakeUp = new AtomicInteger()::incrementAndGet;
    firstWorker.key.setWakeUpCallback(firstWakeUp);
    waitingOnFirstWorker.key.setWakeUpCallback(firstWakeUp);
    secondWorker.key.setWakeUpCallback(secondWakeUp);
    waitingOnSecondWorker.key.setWakeUpCallback(secondWakeUp);
    final List<Reservation> testReservations =
        List.of(firstWorker, secondWorker, waitingOnFirstWorker, waitingOnSecondWorker);
    try {
      Assert.assertTrue(tryAcquire(manager, firstWorker));
      Assert.assertTrue(tryAcquire(manager, secondWorker));
      Assert.assertFalse(tryAcquire(manager, waitingOnFirstWorker));
      Assert.assertFalse(tryAcquire(manager, waitingOnSecondWorker));

      // The two parsers share a pipe/region but finish in reverse order. Releasing the second
      // reservation must wake only its worker, rather than freeing the first worker's slot.
      manager.releaseTsFileParserMemory(
          secondWorker.pipeName,
          secondWorker.creationTime,
          secondWorker.dataRegionId,
          secondWorker.key);
      secondWorker.acquired = false;
      Assert.assertTrue(waitingOnFirstWorker.key.isWaitingForSignal());
      Assert.assertFalse(waitingOnSecondWorker.key.isWaitingForSignal());
      Assert.assertTrue(tryAcquire(manager, waitingOnSecondWorker));
      Assert.assertFalse(tryAcquire(manager, waitingOnFirstWorker));

      manager.releaseTsFileParserMemory(
          firstWorker.pipeName,
          firstWorker.creationTime,
          firstWorker.dataRegionId,
          firstWorker.key);
      firstWorker.acquired = false;
      Assert.assertTrue(tryAcquire(manager, waitingOnFirstWorker));
      Assert.assertEquals(2, manager.getReservedTsFileParserCount());
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        if (reservation.acquired) {
          manager.releaseTsFileParserMemory(
              reservation.pipeName,
              reservation.creationTime,
              reservation.dataRegionId,
              reservation.key);
        }
      }
    }
    Assert.assertEquals(0, manager.getReservedTsFileParserCount());
    Assert.assertEquals(0, manager.getWaitingTsFileParserCount());
  }

  @Test
  public void testAdmissionWindowRespectsPipeFairnessAcrossRegions() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation blockerA = new Reservation("blockerA", 0);
    final Reservation blockerB = new Reservation("blockerB", 0);
    final Reservation pipeARegion1 = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion2 = new Reservation("pipeA", 1, "2");
    final Reservation pipeB = new Reservation("pipeB", 2);
    final List<Reservation> testReservations =
        List.of(blockerA, blockerB, pipeARegion1, pipeARegion2, pipeB);
    try {
      Assert.assertTrue(tryAcquire(manager, blockerA));
      Assert.assertTrue(tryAcquire(manager, blockerB));
      Assert.assertFalse(tryAcquire(manager, pipeARegion1));
      Assert.assertFalse(tryAcquire(manager, pipeARegion2));
      Assert.assertFalse(tryAcquire(manager, pipeB));
      release(manager, blockerA);
      release(manager, blockerB);

      // Even with soft memory headroom for both slots, admit another pipe before a second region
      // of the first pipe. This keeps the admission window fair independently of memory pressure.
      Assert.assertFalse(tryAcquire(manager, pipeARegion2));
      Assert.assertTrue(tryAcquire(manager, pipeB));
      Assert.assertTrue(tryAcquire(manager, pipeARegion1));
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testAdmissionWindowUsesAvailableSlotsWhenOnlyOnePipeIsWaiting() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation blockerA = new Reservation("blockerA", 0);
    final Reservation blockerB = new Reservation("blockerB", 0);
    final Reservation pipeARegion1 = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion2 = new Reservation("pipeA", 1, "2");
    final List<Reservation> testReservations =
        List.of(blockerA, blockerB, pipeARegion1, pipeARegion2);
    try {
      Assert.assertTrue(tryAcquire(manager, blockerA));
      Assert.assertTrue(tryAcquire(manager, blockerB));
      Assert.assertFalse(tryAcquire(manager, pipeARegion1));
      Assert.assertFalse(tryAcquire(manager, pipeARegion2));
      release(manager, blockerA);
      release(manager, blockerB);

      Assert.assertTrue(tryAcquire(manager, pipeARegion1));
      Assert.assertTrue(tryAcquire(manager, pipeARegion2));
      Assert.assertEquals(2, manager.getReservedTsFileParserCount());
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testAdmissionWindowHonorsPerPipeRegionLimitAboveOne() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(4);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(2);
    Assert.assertEquals(2, commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion());
    final PipeMemoryManager manager = createTestMemoryManager();
    final List<Reservation> blockers = new ArrayList<>();
    final List<Reservation> waiting = new ArrayList<>();
    final AtomicInteger[] wakeUps = new AtomicInteger[3];
    for (int i = 0; i < 4; i++) {
      final Reservation blocker = new Reservation("blocker" + i, 0);
      blockers.add(blocker);
    }
    for (int i = 0; i < 3; i++) {
      final Reservation request = new Reservation("pipeA", 1);
      waiting.add(request);
      wakeUps[i] = new AtomicInteger();
      request.key.setWakeUpCallback(wakeUps[i]::incrementAndGet);
    }
    final List<Reservation> testReservations = new ArrayList<>(blockers);
    testReservations.addAll(waiting);
    try {
      for (final Reservation blocker : blockers) {
        Assert.assertTrue(tryAcquire(manager, blocker));
      }
      for (final Reservation request : waiting) {
        Assert.assertFalse(tryAcquire(manager, request));
      }
      blockers.forEach(blocker -> release(manager, blocker));
      manager.notifyNextTsFileParserMemoryReservation();

      Assert.assertEquals(1, wakeUps[0].get());
      Assert.assertEquals(1, wakeUps[1].get());
      Assert.assertEquals(0, wakeUps[2].get());
      Assert.assertTrue(tryAcquire(manager, waiting.get(1)));
      Assert.assertTrue(tryAcquire(manager, waiting.get(0)));
      Assert.assertEquals(2, manager.getReservedTsFileParserCount());
      Assert.assertFalse(tryAcquire(manager, waiting.get(2)));
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testNewPipesCannotOvertakeNotifiedRequestsAfterReverseAdmission() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation blockerA = new Reservation("blockerA", 0);
    final Reservation blockerB = new Reservation("blockerB", 0);
    final Reservation oldest = new Reservation("oldest", 1);
    final Reservation multiRegion1 = new Reservation("multi", 2, "1");
    final Reservation multiRegion2 = new Reservation("multi", 2, "2");
    final List<Reservation> testReservations = new ArrayList<>();
    testReservations.addAll(List.of(blockerA, blockerB, oldest, multiRegion1, multiRegion2));
    try {
      Assert.assertTrue(tryAcquire(manager, blockerA));
      Assert.assertTrue(tryAcquire(manager, blockerB));
      Assert.assertFalse(tryAcquire(manager, oldest));
      Assert.assertFalse(tryAcquire(manager, multiRegion1));
      Assert.assertFalse(tryAcquire(manager, multiRegion2));
      release(manager, blockerA);
      release(manager, blockerB);
      Assert.assertFalse(oldest.key.isWaitingForSignal());
      Assert.assertTrue(tryAcquire(manager, multiRegion1));

      // A continuously replenished tail must not steal the remaining notified request's slot.
      for (int i = 0; i < 10; i++) {
        final Reservation newcomer = new Reservation("newcomer" + i, 3);
        testReservations.add(newcomer);
        Assert.assertFalse(tryAcquire(manager, newcomer));
      }
      Assert.assertTrue(tryAcquire(manager, oldest));
      Assert.assertFalse(tryAcquire(manager, multiRegion2));
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testImmediateAdmissionsCannotContinuouslyOvertakeWaitingPipe() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(2);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation blockerA = new Reservation("blockerA", 0);
    final Reservation blockerB = new Reservation("blockerB", 0);
    final Reservation oldest = new Reservation("pipeA", 1);
    final Reservation second = new Reservation("pipeA", 1);
    final Reservation firstNewcomer = new Reservation("firstNewcomer", 2);
    final List<Reservation> testReservations =
        new ArrayList<>(List.of(blockerA, blockerB, oldest, second, firstNewcomer));
    try {
      Assert.assertTrue(tryAcquire(manager, blockerA));
      Assert.assertTrue(tryAcquire(manager, blockerB));
      Assert.assertFalse(tryAcquire(manager, oldest));
      Assert.assertFalse(tryAcquire(manager, second));
      release(manager, blockerA);
      release(manager, blockerB);
      Assert.assertTrue(tryAcquire(manager, second));

      // Another pipe can take a fair turn, even when its first attempt needs no retry. That turn
      // must advance the cursor so a stream of new pipes cannot indefinitely bypass pipe A.
      Assert.assertTrue(tryAcquire(manager, firstNewcomer));
      release(manager, firstNewcomer);
      for (int i = 0; i < 10; i++) {
        final Reservation newcomer = new Reservation("newcomer" + i, 3);
        testReservations.add(newcomer);
        Assert.assertFalse(tryAcquire(manager, newcomer));
      }
      Assert.assertTrue(tryAcquire(manager, oldest));
      Assert.assertEquals(2, manager.getReservedTsFileParserCount());
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testSoftMemoryWindowAccountsForEarlierTurnsOfSamePipe() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final PipeMemoryManager manager = createTestMemoryManager();
    final Reservation blockerA = new Reservation("blockerA", 0);
    final Reservation blockerB = new Reservation("blockerB", 0);
    final Reservation oldest = new Reservation("pipeA", 1, "1");
    final Reservation second = new Reservation("pipeA", 1, "2");
    final Reservation otherPipe = new Reservation("pipeB", 2);
    final AtomicInteger secondWakeUps = new AtomicInteger();
    second.key.setWakeUpCallback(secondWakeUps::incrementAndGet);
    final AtomicInteger otherPipeWakeUps = new AtomicInteger();
    otherPipe.key.setWakeUpCallback(otherPipeWakeUps::incrementAndGet);
    final List<Reservation> testReservations =
        List.of(blockerA, blockerB, oldest, second, otherPipe);
    try {
      Assert.assertTrue(tryAcquire(manager, blockerA));
      Assert.assertTrue(tryAcquire(manager, blockerB));
      Assert.assertFalse(tryAcquire(manager, oldest));
      Assert.assertFalse(tryAcquire(manager, second));
      Assert.assertFalse(tryAcquire(manager, otherPipe));
      final long totalMemory = manager.getTotalNonFloatingMemorySizeInBytes();
      final double tabletLimit =
          (commonConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                  + commonConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold()
                      / 2)
              * totalMemory;
      final double combinedLimit =
          (commonConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                  + commonConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold())
              * totalMemory;
      // One turn fits below the soft threshold; two fit only below the hard threshold.
      commonConfig.setPipeTsFileParserMemory((long) (Math.min(tabletLimit, combinedLimit) * 0.49));
      release(manager, blockerA);
      release(manager, blockerB);

      Assert.assertFalse(oldest.key.isWaitingForSignal());
      Assert.assertEquals(0, secondWakeUps.get());
      Assert.assertEquals(1, otherPipeWakeUps.get());
      Assert.assertFalse(tryAcquire(manager, second));
      Assert.assertTrue(tryAcquire(manager, oldest));
      Assert.assertFalse(tryAcquire(manager, second));
      Assert.assertTrue(tryAcquire(manager, otherPipe));
      release(manager, oldest);
      Assert.assertTrue(tryAcquire(manager, second));
    } finally {
      for (final Reservation reservation : testReservations) {
        manager.cancelTsFileParserMemoryReservation(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
        release(manager, reservation);
      }
    }
  }

  @Test
  public void testAdmissionWindowIsBoundedByAvailableMemory() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(4);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final List<Reservation> blockers = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      final Reservation blocker = new Reservation("blocker" + i, 0);
      blockers.add(blocker);
      Assert.assertTrue(tryAcquire(blocker));
    }
    final Reservation pipeA = new Reservation("pipeA", 1);
    final Reservation pipeB = new Reservation("pipeB", 2);
    final AtomicInteger pipeAWakeUps = new AtomicInteger();
    final AtomicInteger pipeBWakeUps = new AtomicInteger();
    pipeA.key.setWakeUpCallback(pipeAWakeUps::incrementAndGet);
    pipeB.key.setWakeUpCallback(pipeBWakeUps::incrementAndGet);
    Assert.assertFalse(tryAcquire(pipeA));
    Assert.assertFalse(tryAcquire(pipeB));
    final double tabletLimit =
        (commonConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                + commonConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold() / 2)
            * memoryManager.getTotalNonFloatingMemorySizeInBytes();
    commonConfig.setPipeTsFileParserMemory((long) (tabletLimit * 0.6));
    blockers.forEach(this::release);

    Assert.assertEquals(1, pipeAWakeUps.get());
    Assert.assertEquals(0, pipeBWakeUps.get());
    Assert.assertFalse(tryAcquire(pipeB));
    Assert.assertTrue(tryAcquire(pipeA));
    Assert.assertFalse(tryAcquire(pipeB));
    release(pipeA);
    Assert.assertTrue(tryAcquire(pipeB));
  }

  @Test
  public void testCancellationClearsWaitStateAndWakesNextRequest() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    final Reservation blocker = new Reservation("blocker", 0);
    final Reservation pipeA = new Reservation("pipeA", 1);
    final Reservation pipeB = new Reservation("pipeB", 2);
    Assert.assertTrue(tryAcquire(blocker));
    Assert.assertFalse(tryAcquire(pipeA));
    Assert.assertFalse(tryAcquire(pipeB));
    Assert.assertTrue(pipeA.key.isWaitingForSignal());
    release(blocker);
    Assert.assertFalse(pipeA.key.isWaitingForSignal());
    Assert.assertTrue(pipeB.key.isWaitingForSignal());

    memoryManager.cancelTsFileParserMemoryReservation("pipeA", 1, "0", pipeA.key);
    Assert.assertFalse(pipeA.key.isWaitingForSignal());
    Assert.assertFalse(pipeB.key.isWaitingForSignal());
    Assert.assertTrue(tryAcquire(pipeB));
  }

  @Test
  public void testFloatingMemoryReleaseWakesAdmissionDuringMaintenance() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
    commonConfig.setPipeTsFileParserMemory(500);
    final AtomicLong floatingUsage = new AtomicLong(1500);
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock("test", null, 2000, MemoryBlockType.DYNAMIC),
            floatingUsage::get);
    final TsFileParserMemoryReservation request = new TsFileParserMemoryReservation();
    final AtomicInteger wakeUps = new AtomicInteger();
    request.setWakeUpCallback(wakeUps::incrementAndGet);
    boolean reserved = false;
    try {
      Assert.assertFalse(manager.tryReserveTsFileParserMemory("pipe", 0, "0", request));
      Assert.assertTrue(request.isWaitingForSignal());
      floatingUsage.set(0);
      manager.tryExpandAllAndCheckConsistency();
      Assert.assertEquals(1, wakeUps.get());
      Assert.assertFalse(request.isWaitingForSignal());
      reserved = manager.tryReserveTsFileParserMemory("pipe", 0, "0", request);
      Assert.assertTrue(reserved);
    } finally {
      manager.cancelTsFileParserMemoryReservation("pipe", 0, "0", request);
      if (reserved) {
        manager.releaseTsFileParserMemory("pipe", 0, "0");
      }
    }
  }

  @Test
  public void testWaitingPipesAreAdmittedInRoundRobinOrder() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation pipeAActive = new Reservation("pipeA", 1);
    final Reservation pipeAFirstWaiting = new Reservation("pipeA", 1);
    final Reservation pipeASecondWaiting = new Reservation("pipeA", 1);
    final Reservation pipeBWaiting = new Reservation("pipeB", 2);

    Assert.assertTrue(tryAcquire(pipeAActive));
    Assert.assertFalse(tryAcquire(pipeAFirstWaiting));
    Assert.assertFalse(tryAcquire(pipeBWaiting));
    Assert.assertFalse(tryAcquire(pipeASecondWaiting));

    release(pipeAActive);
    Assert.assertTrue(tryAcquire(pipeAFirstWaiting));
    release(pipeAFirstWaiting);

    // Pipe A still has another waiting TsFile, but it was rotated behind pipe B after admission.
    Assert.assertFalse(tryAcquire(pipeASecondWaiting));
    Assert.assertTrue(tryAcquire(pipeBWaiting));
    release(pipeBWaiting);

    Assert.assertTrue(tryAcquire(pipeASecondWaiting));
  }

  @Test
  public void testGlobalAndPerPipeRegionLimitsAreBothEnforced() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation pipeAFirst = new Reservation("pipeA", 1);
    final Reservation pipeASecond = new Reservation("pipeA", 1);
    final Reservation pipeB = new Reservation("pipeB", 2);
    final Reservation pipeC = new Reservation("pipeC", 3);

    Assert.assertTrue(tryAcquire(pipeAFirst));
    Assert.assertFalse(tryAcquire(pipeASecond));
    Assert.assertTrue(tryAcquire(pipeB));
    Assert.assertFalse(tryAcquire(pipeC));

    release(pipeAFirst);
    Assert.assertTrue(tryAcquire(pipeASecond));
    Assert.assertFalse(tryAcquire(pipeC));

    release(pipeB);
    Assert.assertTrue(tryAcquire(pipeC));
  }

  @Test
  public void testDifferentRegionsOfSamePipeCanRunConcurrently() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation pipeARegion1First = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion1Second = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion2 = new Reservation("pipeA", 1, "2");

    Assert.assertTrue(tryAcquire(pipeARegion1First));
    Assert.assertFalse(tryAcquire(pipeARegion1Second));
    Assert.assertTrue(tryAcquire(pipeARegion2));
  }

  @Test
  public void testWaitingRegionsWithinPipeAreAdmittedInRoundRobinOrder() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation blocker = new Reservation("blocker", 0);
    final Reservation pipeARegion1First = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion1Second = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion2 = new Reservation("pipeA", 1, "2");

    Assert.assertTrue(tryAcquire(blocker));
    Assert.assertFalse(tryAcquire(pipeARegion1First));
    Assert.assertFalse(tryAcquire(pipeARegion1Second));
    Assert.assertFalse(tryAcquire(pipeARegion2));

    release(blocker);
    Assert.assertTrue(tryAcquire(pipeARegion1First));
    release(pipeARegion1First);

    Assert.assertFalse(tryAcquire(pipeARegion1Second));
    Assert.assertTrue(tryAcquire(pipeARegion2));
    release(pipeARegion2);

    Assert.assertTrue(tryAcquire(pipeARegion1Second));
  }

  @Test
  public void testPipeFairnessIsNotWeightedByRegionCount() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation blocker = new Reservation("blocker", 0);
    final Reservation pipeARegion1 = new Reservation("pipeA", 1, "1");
    final Reservation pipeARegion2 = new Reservation("pipeA", 1, "2");
    final Reservation pipeARegion3 = new Reservation("pipeA", 1, "3");
    final Reservation pipeBRegion1 = new Reservation("pipeB", 2, "1");

    Assert.assertTrue(tryAcquire(blocker));
    Assert.assertFalse(tryAcquire(pipeARegion1));
    Assert.assertFalse(tryAcquire(pipeARegion2));
    Assert.assertFalse(tryAcquire(pipeARegion3));
    Assert.assertFalse(tryAcquire(pipeBRegion1));

    release(blocker);
    Assert.assertTrue(tryAcquire(pipeARegion1));
    release(pipeARegion1);

    Assert.assertFalse(tryAcquire(pipeARegion2));
    Assert.assertTrue(tryAcquire(pipeBRegion1));
    release(pipeBRegion1);

    Assert.assertTrue(tryAcquire(pipeARegion2));
  }

  @Test
  public void testPipeFairnessSurvivesTransientSingleRegionQueueGap() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation blocker = new Reservation("blocker", 0);
    final Reservation multiRegion1 = new Reservation("multi", 1, "1");
    final Reservation multiRegion2 = new Reservation("multi", 1, "2");
    final Reservation multiRegion3 = new Reservation("multi", 1, "3");
    final Reservation singleFirst = new Reservation("single", 2, "1");
    final Reservation singleSecond = new Reservation("single", 2, "1");

    Assert.assertTrue(tryAcquire(blocker));
    Assert.assertFalse(tryAcquire(multiRegion1));
    Assert.assertFalse(tryAcquire(multiRegion2));
    Assert.assertFalse(tryAcquire(multiRegion3));
    Assert.assertFalse(tryAcquire(singleFirst));

    release(blocker);
    Assert.assertTrue(tryAcquire(multiRegion1));
    release(multiRegion1);

    Assert.assertTrue(tryAcquire(singleFirst));
    release(singleFirst);

    // The single-region pipe temporarily has no admission request while it advances to its next
    // TsFile, so the multi-region pipe can use the otherwise idle parser slot.
    Assert.assertTrue(tryAcquire(multiRegion2));
    Assert.assertFalse(tryAcquire(singleSecond));
    release(multiRegion2);

    // Once the single-region pipe is waiting again, the remembered pipe-level cursor must prevent
    // another region of the multi-region pipe from taking a second consecutive turn.
    Assert.assertFalse(tryAcquire(multiRegion3));
    Assert.assertTrue(tryAcquire(singleSecond));
  }

  @Test
  public void testSoftMemoryHeadroomIsReservedForPipeWithoutParser() {
    commonConfig.setPipeTsFileParserInFlightMaxNum(2);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(2);

    final double tabletMemoryLimit =
        (commonConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                + commonConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold() / 2)
            * memoryManager.getTotalNonFloatingMemorySizeInBytes();
    final double tabletAndTsFileMemoryLimit =
        (commonConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                + commonConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold())
            * memoryManager.getTotalNonFloatingMemorySizeInBytes();
    commonConfig.setPipeTsFileParserMemory(
        Math.max(1, (long) (Math.min(tabletMemoryLimit, tabletAndTsFileMemoryLimit) * 0.49)));

    final Reservation pipeAActive = new Reservation("pipeA", 1, "1");
    final Reservation pipeAWaiting = new Reservation("pipeA", 1, "2");
    final Reservation pipeBWaiting = new Reservation("pipeB", 2, "1");

    Assert.assertTrue(tryAcquire(pipeAActive));
    Assert.assertFalse(tryAcquire(pipeAWaiting));

    // The second parser would fit only below the hard threshold. Pipe A already has a parser, so
    // the headroom must go to pipe B even though pipe A is ahead in the waiting queue.
    Assert.assertTrue(tryAcquire(pipeBWaiting));
  }

  @Test
  public void testConcurrentTsFilesFromMultiplePipesAreNotStarved() throws Exception {
    commonConfig.setPipeTsFileParserInFlightMaxNum(1);
    commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);

    final Reservation blocker = new Reservation("blocker", 0);
    Assert.assertTrue(tryAcquire(blocker));

    // Each reservation represents a distinct TsFile event. Pipe A deliberately has more waiting
    // TsFiles so the test can detect whether it monopolizes the single parser slot.
    final List<Reservation> waitingTsFiles = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      waitingTsFiles.add(new Reservation("pipeA", 1));
    }
    for (int i = 0; i < 2; i++) {
      waitingTsFiles.add(new Reservation("pipeB", 2));
      waitingTsFiles.add(new Reservation("pipeC", 3));
    }
    reservations.addAll(waitingTsFiles);

    final List<String> acquisitionOrder = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch ready = new CountDownLatch(waitingTsFiles.size());
    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch enqueued = new CountDownLatch(waitingTsFiles.size());
    final ExecutorService executor = Executors.newFixedThreadPool(waitingTsFiles.size());
    final List<Future<Boolean>> futures = new ArrayList<>();

    try {
      for (final Reservation reservation : waitingTsFiles) {
        futures.add(
            executor.submit(
                () -> {
                  ready.countDown();
                  start.await();

                  boolean acquired = tryAcquireWithoutTracking(reservation);
                  enqueued.countDown();
                  // Allow time for all contenders to enqueue before the blocker is released.
                  final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                  while (!acquired && System.nanoTime() < deadline) {
                    reservation.key.await(
                        Math.max(
                            1,
                            TimeUnit.NANOSECONDS.toMillis(
                                Math.max(1, deadline - System.nanoTime()))));
                    acquired = tryAcquireWithoutTracking(reservation);
                  }
                  if (!acquired) {
                    return false;
                  }

                  acquisitionOrder.add(reservation.pipeName);
                  Thread.sleep(5);
                  release(reservation);
                  return true;
                }));
      }

      Assert.assertTrue(ready.await(30, TimeUnit.SECONDS));
      start.countDown();
      Assert.assertTrue(enqueued.await(30, TimeUnit.SECONDS));
      release(blocker);

      for (final Future<Boolean> future : futures) {
        Assert.assertTrue(future.get(30, TimeUnit.SECONDS));
      }
      Assert.assertEquals(waitingTsFiles.size(), acquisitionOrder.size());
      Assert.assertEquals(3, new HashSet<>(acquisitionOrder.subList(0, 3)).size());
    } finally {
      release(blocker);
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private boolean tryAcquire(final Reservation reservation) {
    if (!reservations.contains(reservation)) {
      reservations.add(reservation);
    }
    reservation.acquired =
        memoryManager.tryReserveTsFileParserMemory(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
    return reservation.acquired;
  }

  private boolean tryAcquire(final PipeMemoryManager manager, final Reservation reservation) {
    reservation.acquired =
        manager.tryReserveTsFileParserMemory(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
    return reservation.acquired;
  }

  private boolean tryAcquireWithoutTracking(final Reservation reservation) {
    reservation.acquired =
        memoryManager.tryReserveTsFileParserMemory(
            reservation.pipeName,
            reservation.creationTime,
            reservation.dataRegionId,
            reservation.key);
    return reservation.acquired;
  }

  private void release(final Reservation reservation) {
    release(memoryManager, reservation);
  }

  private void release(final PipeMemoryManager manager, final Reservation reservation) {
    if (!reservation.acquired) {
      return;
    }
    manager.releaseTsFileParserMemory(
        reservation.pipeName, reservation.creationTime, reservation.dataRegionId);
    reservation.acquired = false;
  }

  @Test
  public void testGetUsedMemorySizeInBytesByPipe() {
    final PipeMemoryManager manager = createTestMemoryManager();
    final List<PipeMemoryBlock> blocks = new ArrayList<>();
    try {
      final PipeMemoryBlock parserBlock =
          manager.forceAllocateIfSufficient(
              "parser", 100, 1.0f, PipeMemoryBlockCategory.PARSER, null, null);
      Assert.assertNotNull(parserBlock);
      blocks.add(parserBlock);
      final PipeMemoryBlock tabletBlock =
          manager.forceAllocateIfSufficient(
              "tablet", 200, 1.0f, PipeMemoryBlockCategory.TABLET, null, null);
      Assert.assertNotNull(tabletBlock);
      blocks.add(tabletBlock);
      final PipeMemoryBlock oldPipeParserBlock =
          manager.forceAllocateIfSufficient(
              "old-parser", 300, 1.0f, PipeMemoryBlockCategory.PARSER, null, null);
      Assert.assertNotNull(oldPipeParserBlock);
      blocks.add(oldPipeParserBlock);
      final PipeMemoryBlock otherPipeParserBlock =
          manager.forceAllocateIfSufficient(
              "other-parser", 400, 1.0f, PipeMemoryBlockCategory.PARSER, null, null);
      Assert.assertNotNull(otherPipeParserBlock);
      blocks.add(otherPipeParserBlock);

      parserBlock.setPipeOwner("pipe", 1);
      tabletBlock.setPipeOwner("pipe", 1);
      oldPipeParserBlock.setPipeOwner("pipe", 2);
      otherPipeParserBlock.setPipeOwner("other-pipe", 1);

      Assert.assertEquals(
          100, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.PARSER));
      Assert.assertEquals(
          200, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.TABLET));
      Assert.assertEquals(
          300, manager.getUsedMemorySizeInBytesByPipe("pipe", 2, PipeMemoryBlockCategory.PARSER));
      Assert.assertEquals(
          400,
          manager.getUsedMemorySizeInBytesByPipe("other-pipe", 1, PipeMemoryBlockCategory.PARSER));
    } finally {
      blocks.forEach(PipeMemoryBlock::close);
    }
  }

  @Test
  public void testGetUsedMemorySizeInBytesByPipeIncludesNestedParserAndTabletBlocks()
      throws Exception {
    commonConfig.setPipeTsFileParserMemory(1000);
    final PipeMemoryManager manager = createTestMemoryManager();
    final List<PipeMemoryBlock> blocks = new ArrayList<>();
    try {
      final PipeMemoryBlock eventBlock =
          manager.forceAllocate("event", 10, PipeMemoryBlockCategory.EVENT, null);
      blocks.add(eventBlock);

      final PipeTsFileParserMemoryBlock parserBlock =
          manager.forceAllocateForTsFileParserWithRetry("nested-parser", 100, "test", eventBlock);
      blocks.add(parserBlock);
      final PipeMemoryBlock parserChild =
          manager.forceAllocateChild(parserBlock, "parser-child", 20);
      blocks.add(parserChild);
      blocks.add(manager.forceAllocateChild(parserChild, "parser-grandchild", 10));

      final PipeTabletMemoryBlock tabletBlock =
          manager.forceAllocateForTabletWithRetry("nested-tablet", 200, eventBlock, null);
      blocks.add(tabletBlock);
      blocks.add(manager.forceAllocateChild(tabletBlock, "tablet-child", 30));
      eventBlock.setPipeOwner("pipe", 1);

      Assert.assertEquals(
          130, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.PARSER));
      Assert.assertEquals(
          230, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.TABLET));
      Assert.assertEquals(
          0, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.EVENT));
    } finally {
      blocks.forEach(PipeMemoryBlock::close);
    }
  }

  @Test
  public void testEventTabletMemoryIsNotReportedAsTablet() {
    final PipeMemoryManager manager = createTestMemoryManager();
    final PipeTabletMemoryBlock eventTabletBlock =
        manager.forceAllocateForTabletWithRetry(
            "event-tablet", 100, PipeMemoryBlockCategory.EVENT, null, null);
    try {
      eventTabletBlock.setPipeOwner("pipe", 1);

      Assert.assertEquals(
          0, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.TABLET));
    } finally {
      eventTabletBlock.close();
    }
  }

  @Test
  public void testSameInheritedPipeOwnerAssignmentRemainsExplicit() {
    final AtomicInteger pipeOwnerUpdateCount = new AtomicInteger();
    final PipeMemoryManager manager =
        new PipeMemoryManager(
            new AtomicLongMemoryBlock("test", null, 2_000_000_000L, MemoryBlockType.DYNAMIC),
            () -> 0) {
          @Override
          synchronized void updatePipeOwner(
              final PipeMemoryBlock block, final PipeMemoryBlock.PipeOwner pipeOwner) {
            pipeOwnerUpdateCount.incrementAndGet();
            super.updatePipeOwner(block, pipeOwner);
          }
        };
    final List<PipeMemoryBlock> blocks = new ArrayList<>();
    try {
      final PipeMemoryBlock eventBlock =
          manager.forceAllocate("event", 10, PipeMemoryBlockCategory.EVENT, null);
      blocks.add(eventBlock);
      final PipeMemoryBlock parserBlock =
          manager.forceAllocate("parser", 100, PipeMemoryBlockCategory.PARSER, null, eventBlock);
      blocks.add(parserBlock);

      eventBlock.setPipeOwner("pipe", 1);
      parserBlock.setPipeOwner("pipe", 1);
      parserBlock.setPipeOwner("pipe", 1);
      Assert.assertEquals(2, pipeOwnerUpdateCount.get());
      eventBlock.setPipeOwner("other-pipe", 2);

      Assert.assertEquals(
          100, manager.getUsedMemorySizeInBytesByPipe("pipe", 1, PipeMemoryBlockCategory.PARSER));
      Assert.assertEquals(
          0,
          manager.getUsedMemorySizeInBytesByPipe("other-pipe", 2, PipeMemoryBlockCategory.PARSER));
    } finally {
      blocks.forEach(PipeMemoryBlock::close);
    }
  }

  @Test
  public void testPipeOwnerChangeWithoutMemoryAppliesToFutureAllocations() {
    final PipeMemoryManager manager = createTestMemoryManager();
    final PipeMemoryBlock parserBlock =
        manager.forceAllocate("parser", 0, PipeMemoryBlockCategory.PARSER, null);
    try {
      parserBlock.setPipeOwner("old-pipe", 1);
      parserBlock.setPipeOwner("new-pipe", 2);
      manager.forceResize(parserBlock, 100);

      Assert.assertEquals(
          0, manager.getUsedMemorySizeInBytesByPipe("old-pipe", 1, PipeMemoryBlockCategory.PARSER));
      Assert.assertEquals(
          100,
          manager.getUsedMemorySizeInBytesByPipe("new-pipe", 2, PipeMemoryBlockCategory.PARSER));
    } finally {
      parserBlock.close();
    }
  }

  private PipeMemoryManager createTestMemoryManager() {
    return new PipeMemoryManager(
        new AtomicLongMemoryBlock("test", null, 2_000_000_000L, MemoryBlockType.DYNAMIC), () -> 0);
  }

  private static class Reservation {

    private final String pipeName;
    private final long creationTime;
    private final String dataRegionId;
    private final TsFileParserMemoryReservation key = new TsFileParserMemoryReservation();
    private volatile boolean acquired;

    private Reservation(final String pipeName, final long creationTime) {
      this(pipeName, creationTime, "0");
    }

    private Reservation(final String pipeName, final long creationTime, final String dataRegionId) {
      this.pipeName = pipeName;
      this.creationTime = creationTime;
      this.dataRegionId = dataRegionId;
    }
  }
}
