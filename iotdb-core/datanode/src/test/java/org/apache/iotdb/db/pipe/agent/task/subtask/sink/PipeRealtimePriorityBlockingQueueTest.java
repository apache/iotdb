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

package org.apache.iotdb.db.pipe.agent.task.subtask.sink;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeCompactedTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeCompactionManager;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class PipeRealtimePriorityBlockingQueueTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testCompletionBarrierIsNotDroppedAfterHeartbeat() {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue();
    final PipeHeartbeatEvent heartbeatEvent = new PipeHeartbeatEvent(1, false);
    final PipeHeartbeatEvent completionBarrier = new PipeHeartbeatEvent(1, false, true);

    Assert.assertTrue(queue.offer(heartbeatEvent));
    Assert.assertTrue(queue.offer(completionBarrier));
    Assert.assertSame(heartbeatEvent, queue.directPoll());
    Assert.assertSame(completionBarrier, queue.directPoll());
  }

  @Test
  public void testHeartbeatAfterCompletionBarrierIsNotDropped() {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue();
    final PipeHeartbeatEvent completionBarrier = new PipeHeartbeatEvent(1, false, true);
    final PipeHeartbeatEvent heartbeat = new PipeHeartbeatEvent(1, false);

    Assert.assertTrue(queue.offer(completionBarrier));
    Assert.assertTrue(queue.offer(heartbeat));
    Assert.assertFalse(queue.offer(new PipeHeartbeatEvent(1, false)));
    Assert.assertSame(completionBarrier, queue.directPoll());
    Assert.assertSame(heartbeat, queue.directPoll());
    Assert.assertNull(queue.directPoll());
  }

  @Test
  public void testWaitedPollRetainsTsFilesUntilAsyncSendCapacityIsAvailable() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final int maxWaitingTsFiles =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize();
    final AtomicInteger waitingTsFiles = new AtomicInteger(maxWaitingTsFiles);
    queue.setOfferTsFileCounter(waitingTsFiles);
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("waiting.tsfile"), new CommitterKey("pipe", 1L, 1, 0), 1L);
    Assert.assertTrue(queue.offer(event));

    for (final int waiting : new int[] {maxWaitingTsFiles, maxWaitingTsFiles + 1}) {
      waitingTsFiles.set(waiting);
      for (int i = 0; i < 3; i++) {
        Assert.assertNull(queue.waitedPoll());
        Assert.assertNull(queue.directPoll());
        Assert.assertEquals(1, queue.getTsFileInsertionEventCount());
        Assert.assertSame(event, queue.peek());
      }
    }

    waitingTsFiles.set(maxWaitingTsFiles - 1);
    Assert.assertSame(event, queue.waitedPoll());
    Assert.assertEquals(0, queue.getTsFileInsertionEventCount());
    verify(event, never()).decreaseReferenceCount(anyString(), anyBoolean());
  }

  @Test
  public void testConcurrentPollReservesOnlyAvailableTsFileStartupSlot() throws Exception {
    final int previousMaxWaitingTsFiles =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize();
    final AtomicInteger startupCount = new AtomicInteger(0);
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final ExecutorService pollers = Executors.newFixedThreadPool(16);
    final CountDownLatch startPollers = new CountDownLatch(1);
    try {
      CommonDescriptor.getInstance().getConfig().setPipeRealTimeQueueMaxWaitingTsFileSize(1);
      queue.setOfferTsFileCounter(startupCount);
      queue.enableTsFileStartupReservation();
      for (int i = 0; i < 16; i++) {
        Assert.assertTrue(
            queue.offer(
                createEvent(
                    newTsFile("parallel-" + i + ".tsfile"),
                    new CommitterKey("pipe", 1L, 1, 0),
                    i)));
      }

      final List<Future<Event>> polls = new ArrayList<>();
      for (int i = 0; i < 16; i++) {
        polls.add(
            pollers.submit(
                () -> {
                  startPollers.await();
                  return queue.directPoll();
                }));
      }
      startPollers.countDown();

      TsFileInsertionEvent polledEvent = null;
      int polledEventCount = 0;
      for (final Future<Event> poll : polls) {
        final Event event = poll.get(5, TimeUnit.SECONDS);
        if (event != null) {
          polledEvent = (TsFileInsertionEvent) event;
          polledEventCount++;
        }
      }

      Assert.assertEquals(1, polledEventCount);
      Assert.assertEquals(1, startupCount.get());
      Assert.assertEquals(15, queue.getTsFileInsertionEventCount());
      Assert.assertTrue(queue.cancelTsFileStartupReservation(polledEvent));
      Assert.assertEquals(0, startupCount.get());
    } finally {
      pollers.shutdownNow();
      pollers.awaitTermination(5, TimeUnit.SECONDS);
      queue.discardAllEvents();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeRealTimeQueueMaxWaitingTsFileSize(previousMaxWaitingTsFiles);
    }
  }

  @Test
  public void testDiscardedPipeKeepsPolledStartupReservationUntilSinkCancelsIt() throws Exception {
    final int previousMaxWaitingTsFiles =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize();
    final AtomicInteger startupCount = new AtomicInteger(0);
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("discarded.tsfile"), committerKey, 1L);
    try {
      CommonDescriptor.getInstance().getConfig().setPipeRealTimeQueueMaxWaitingTsFileSize(1);
      queue.setOfferTsFileCounter(startupCount);
      queue.enableTsFileStartupReservation();
      Assert.assertTrue(queue.offer(event));
      Assert.assertSame(event, queue.directPoll());
      Assert.assertEquals(1, startupCount.get());

      queue.discardEventsOfPipe(committerKey);

      Assert.assertEquals(1, startupCount.get());
      Assert.assertNull(queue.directPoll());
      Assert.assertTrue(queue.cancelTsFileStartupReservation(event));
      Assert.assertEquals(0, startupCount.get());
    } finally {
      queue.discardAllEvents();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeRealTimeQueueMaxWaitingTsFileSize(previousMaxWaitingTsFiles);
    }
  }

  @Test
  public void testWaitedPollDeliversHeartbeatsWhileTsFileSendQueueIsFull() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    queue.setOfferTsFileCounter(
        new AtomicInteger(PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize()));
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("waiting.tsfile"), new CommitterKey("pipe", 1L, 1, 0), 1L);
    final PipeHeartbeatEvent heartbeat = new PipeHeartbeatEvent(1, false);
    final PipeHeartbeatEvent completionBarrier = new PipeHeartbeatEvent(1, false, true);
    Assert.assertTrue(queue.offer(event));
    Assert.assertTrue(queue.offer(heartbeat));
    Assert.assertTrue(queue.offer(completionBarrier));

    Assert.assertSame(heartbeat, queue.waitedPoll());
    Assert.assertSame(completionBarrier, queue.waitedPoll());
    Assert.assertNull(queue.waitedPoll());
    Assert.assertSame(event, queue.peek());
    Assert.assertEquals(1, queue.getTsFileInsertionEventCount());
  }

  @Test
  public void testHeartbeatWakesBackpressuredPoll() throws Exception {
    final long previousBlockingTimeMs =
        PipeConfig.getInstance().getPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs();
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    queue.setOfferTsFileCounter(
        new AtomicInteger(PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize()));
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("waiting.tsfile"), new CommitterKey("pipe", 1L, 1, 0), 1L);
    Assert.assertTrue(queue.offer(event));
    final FutureTask<Event> poll = new FutureTask<>(queue::waitedPoll);
    final Thread pollingThread = new Thread(poll);
    try {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(10_000);
      pollingThread.start();
      await()
          .atMost(5, TimeUnit.SECONDS)
          .until(() -> pollingThread.getState() == Thread.State.TIMED_WAITING);

      final PipeHeartbeatEvent heartbeat = new PipeHeartbeatEvent(1, false);
      Assert.assertTrue(queue.offer(heartbeat));
      Assert.assertSame(heartbeat, poll.get(1, TimeUnit.SECONDS));
      Assert.assertSame(event, queue.peek());
    } finally {
      pollingThread.interrupt();
      pollingThread.join(5_000);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(previousBlockingTimeMs);
    }
  }

  @Test
  public void testWaitedPollRechecksCapacityAfterWaitingForAnEvent() throws Exception {
    final long previousBlockingTimeMs =
        PipeConfig.getInstance().getPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs();
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final AtomicInteger waitingTsFiles = new AtomicInteger(0);
    queue.setOfferTsFileCounter(waitingTsFiles);
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("waiting.tsfile"), new CommitterKey("pipe", 1L, 1, 0), 1L);
    final FutureTask<Event> poll = new FutureTask<>(queue::waitedPoll);
    final Thread pollingThread = new Thread(poll);
    try {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(1_000);
      pollingThread.start();
      await()
          .pollInterval(5, TimeUnit.MILLISECONDS)
          .atMost(5, TimeUnit.SECONDS)
          .until(() -> pollingThread.getState() == Thread.State.TIMED_WAITING);

      waitingTsFiles.set(PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize());
      Assert.assertTrue(queue.offer(event));
      Assert.assertNull(poll.get(2, TimeUnit.SECONDS));
      Assert.assertSame(event, queue.peek());
      Assert.assertEquals(1, queue.getTsFileInsertionEventCount());
    } finally {
      pollingThread.interrupt();
      pollingThread.join(5_000);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(previousBlockingTimeMs);
    }
  }

  @Test
  public void testWaitedPollPreservesPendingFilesForCompaction() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final int maxWaitingTsFiles =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize();
    final AtomicInteger waitingTsFiles = new AtomicInteger(maxWaitingTsFiles);
    queue.setOfferTsFileCounter(waitingTsFiles);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile0 = newTsFile("source0.tsfile");
    final File sourceFile1 = newTsFile("source1.tsfile");
    final File targetFile = newTsFile("target.tsfile");
    final PipeTsFileInsertionEvent sourceEvent0 = createEvent(sourceFile0, committerKey, 1L);
    final PipeTsFileInsertionEvent sourceEvent1 = createEvent(sourceFile1, committerKey, 2L);
    Assert.assertTrue(queue.offer(sourceEvent0));
    Assert.assertTrue(queue.offer(sourceEvent1));
    Assert.assertNull(queue.waitedPoll());

    queue.replace(
        "1",
        new HashSet<>(
            Arrays.asList(new TsFileResource(sourceFile0), new TsFileResource(sourceFile1))),
        Collections.singletonList(new TsFileResource(targetFile)));

    Assert.assertEquals(1, queue.getTsFileInsertionEventCount());
    Assert.assertNull(queue.waitedPoll());
    waitingTsFiles.decrementAndGet();
    final Event event = queue.waitedPoll();
    Assert.assertTrue(event instanceof PipeCompactedTsFileInsertionEvent);
    final PipeCompactedTsFileInsertionEvent compactedEvent =
        (PipeCompactedTsFileInsertionEvent) event;
    try {
      Assert.assertEquals(
          targetFile.getAbsoluteFile(), compactedEvent.getSourceTsFile().getAbsoluteFile());
      Assert.assertEquals(
          new HashSet<>(Arrays.asList(1L, 2L)), new HashSet<>(compactedEvent.getCommitIds()));
      Assert.assertEquals(0, queue.getTsFileInsertionEventCount());
      verify(sourceEvent0)
          .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
      verify(sourceEvent1)
          .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
    } finally {
      compactedEvent.decreaseReferenceCount(
          PipeRealtimePriorityBlockingQueue.class.getName(), false);
    }
  }

  @Test
  public void testCompactedHistoricalEventPinsTargetStorageFile() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final File targetFile = newTsFile("target.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);
    doReturn(true).when(sourceEvent).isGeneratedByHistoricalExtractor();
    doReturn(true).when(sourceEvent).isWithMod();

    Assert.assertTrue(queue.offer(sourceEvent));
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(targetFile)));

    final Event event = queue.directPoll();
    Assert.assertTrue(event instanceof PipeCompactedTsFileInsertionEvent);
    final PipeCompactedTsFileInsertionEvent compactedEvent =
        (PipeCompactedTsFileInsertionEvent) event;
    try {
      Assert.assertTrue(compactedEvent.isGeneratedByHistoricalExtractor());
      Assert.assertFalse(compactedEvent.isWithMod());
      Assert.assertTrue(
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(targetFile, "pipe_1")
              .exists());
    } finally {
      compactedEvent.decreaseReferenceCount(
          PipeRealtimePriorityBlockingQueue.class.getName(), false);
    }
  }

  @Test
  public void testEmitCompactionResultSkipsDeletedTargets() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final PipeCompactionManager compactionManager = createCompactionManager(queue);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile0 = newTsFile("source0.tsfile");
    final File sourceFile1 = newTsFile("source1.tsfile");
    final File targetFile0 = newTsFile("target0.tsfile");
    final File targetFile1 = newTsFile("target1.tsfile");
    final TsFileResource deletedTarget0 =
        new TsFileResource(new File(targetFile0.getParentFile(), "unused0.inner"));
    final TsFileResource deletedTarget1 =
        new TsFileResource(new File(targetFile0.getParentFile(), "unused1.inner"));
    deletedTarget0.forceMarkDeleted();
    deletedTarget1.forceMarkDeleted();
    final PipeTsFileInsertionEvent sourceEvent0 = createEvent(sourceFile0, committerKey, 1L);
    final PipeTsFileInsertionEvent sourceEvent1 = createEvent(sourceFile1, committerKey, 2L);
    queue.offer(sourceEvent0);
    queue.offer(sourceEvent1);

    compactionManager.emitResult(
        "root.db",
        "1",
        0,
        Arrays.asList(new TsFileResource(sourceFile0), new TsFileResource(sourceFile1)),
        Collections.emptyList(),
        Arrays.asList(
            deletedTarget0,
            new TsFileResource(targetFile0),
            new TsFileResource(targetFile1),
            deletedTarget1));

    final List<Event> queuedEvents = new ArrayList<>();
    queue.forEach(queuedEvents::add);
    Assert.assertEquals(2, queuedEvents.size());
    Assert.assertTrue(queuedEvents.get(0) instanceof PipeCompactedTsFileInsertionEvent);
    Assert.assertTrue(queuedEvents.get(1) instanceof PipeCompactedTsFileInsertionEvent);
    final PipeCompactedTsFileInsertionEvent compactedEvent0 =
        (PipeCompactedTsFileInsertionEvent) queuedEvents.get(0);
    final PipeCompactedTsFileInsertionEvent compactedEvent1 =
        (PipeCompactedTsFileInsertionEvent) queuedEvents.get(1);
    try {
      Assert.assertEquals(
          targetFile0.getAbsoluteFile(), compactedEvent0.getSourceTsFile().getAbsoluteFile());
      Assert.assertEquals(
          targetFile1.getAbsoluteFile(), compactedEvent1.getSourceTsFile().getAbsoluteFile());
      Assert.assertTrue(
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(targetFile0, "pipe_1")
              .exists());
      Assert.assertTrue(
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(targetFile1, "pipe_1")
              .exists());
      Assert.assertEquals(
          new HashSet<>(Arrays.asList(1L, 2L)), new HashSet<>(compactedEvent1.getCommitIds()));
      Assert.assertFalse(compactedEvent0.isShouldReportOnCommit());
      Assert.assertTrue(compactedEvent1.isShouldReportOnCommit());
      verify(sourceEvent0)
          .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
      verify(sourceEvent1)
          .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
    } finally {
      compactedEvent0.decreaseReferenceCount(
          PipeRealtimePriorityBlockingQueue.class.getName(), false);
      compactedEvent1.decreaseReferenceCount(
          PipeRealtimePriorityBlockingQueue.class.getName(), false);
      queue.clear();
    }
  }

  @Test
  public void testEmitCompactionResultProcessesSharedQueueOnce() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue =
        Mockito.spy(new PipeRealtimePriorityBlockingQueue(true));
    final PipeSinkSubtaskLifeCycle firstLifeCycle = Mockito.mock(PipeSinkSubtaskLifeCycle.class);
    final PipeSinkSubtaskLifeCycle secondLifeCycle = Mockito.mock(PipeSinkSubtaskLifeCycle.class);
    doReturn(queue).when(firstLifeCycle).getPendingQueue();
    doReturn(queue).when(secondLifeCycle).getPendingQueue();
    final PipeCompactionManager compactionManager = new PipeCompactionManager();
    compactionManager.registerPipeConnectorSubtaskLifeCycle(firstLifeCycle);
    compactionManager.registerPipeConnectorSubtaskLifeCycle(secondLifeCycle);

    compactionManager.emitResult(
        "root.db",
        "1",
        0,
        Collections.singletonList(new TsFileResource(newTsFile("shared-source.tsfile"))),
        Collections.emptyList(),
        Collections.singletonList(new TsFileResource(newTsFile("shared-target.tsfile"))));

    verify(queue, Mockito.times(1)).replace(Mockito.eq("1"), Mockito.anySet(), Mockito.anyList());
  }

  @Test
  public void testMultipleTargetCommitBarrierWaitsForEveryTarget() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final PipeCompactionManager compactionManager = createCompactionManager(queue);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("barrier-source.tsfile");
    final File targetFile0 = newTsFile("barrier-target0.tsfile");
    final File targetFile1 = newTsFile("barrier-target1.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);
    final Runnable sourceCommitHook = () -> {};
    sourceEvent.addOnCommittedHook(sourceCommitHook);
    queue.offer(sourceEvent);

    compactionManager.emitResult(
        "root.db",
        "1",
        0,
        Collections.singletonList(new TsFileResource(sourceFile)),
        Collections.emptyList(),
        Arrays.asList(new TsFileResource(targetFile0), new TsFileResource(targetFile1)));

    final PipeCompactedTsFileInsertionEvent firstTarget =
        (PipeCompactedTsFileInsertionEvent) queue.directPoll();
    final PipeCompactedTsFileInsertionEvent lastTarget =
        (PipeCompactedTsFileInsertionEvent) queue.directPoll();
    final PipeCompactedTsFileInsertionEvent.CommitBarrier commitBarrier =
        firstTarget.getCommitBarriers().iterator().next();

    try {
      Assert.assertFalse(sourceEvent.needToCommit());
      Assert.assertTrue(sourceEvent.getOnCommittedHooks().isEmpty());
      Assert.assertFalse(firstTarget.needToCommit());
      Assert.assertFalse(lastTarget.needToCommit());
      Assert.assertTrue(lastTarget.getOnCommittedHooks().contains(sourceCommitHook));
      Assert.assertSame(commitBarrier, lastTarget.getCommitBarriers().iterator().next());
      lastTarget.decreaseReferenceCount("test", true);
      Assert.assertFalse(commitBarrier.isCommitted());

      firstTarget.decreaseReferenceCount("test", true);
      Assert.assertTrue(commitBarrier.isCommitted());
    } finally {
      if (!firstTarget.isReleased()) {
        firstTarget.clearReferenceCount("test");
      }
      if (!lastTarget.isReleased()) {
        lastTarget.clearReferenceCount("test");
      }
    }
  }

  @Test
  public void testPartialCascadedReplacementKeepsCommitBarrier() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile0 = newTsFile("barrier-source0.tsfile");
    final File sourceFile1 = newTsFile("barrier-source1.tsfile");
    final File firstTargetFile0 = newTsFile("barrier-first-target0.tsfile");
    final File firstTargetFile1 = newTsFile("barrier-first-target1.tsfile");
    final File secondTargetFile = newTsFile("barrier-second-target.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile0, committerKey, 1L);
    final Runnable sourceCommitHook = () -> {};
    sourceEvent.addOnCommittedHook(sourceCommitHook);
    queue.offer(sourceEvent);
    queue.offer(createEvent(sourceFile1, committerKey, 2L));
    queue.replace(
        "1",
        new HashSet<>(
            Arrays.asList(new TsFileResource(sourceFile0), new TsFileResource(sourceFile1))),
        Arrays.asList(new TsFileResource(firstTargetFile0), new TsFileResource(firstTargetFile1)));

    final PipeCompactedTsFileInsertionEvent.CommitBarrier firstCommitBarrier =
        ((PipeCompactedTsFileInsertionEvent) queue.peek()).getCommitBarriers().iterator().next();
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(firstTargetFile0)),
        Collections.singletonList(new TsFileResource(secondTargetFile)));

    final List<PipeCompactedTsFileInsertionEvent> queuedEvents = new ArrayList<>();
    queuedEvents.add((PipeCompactedTsFileInsertionEvent) queue.directPoll());
    queuedEvents.add((PipeCompactedTsFileInsertionEvent) queue.directPoll());
    final PipeCompactedTsFileInsertionEvent replacement =
        queuedEvents.stream()
            .filter(event -> event.getSourceTsFile().equals(secondTargetFile))
            .findFirst()
            .orElseThrow();
    final PipeCompactedTsFileInsertionEvent remainingTarget =
        queuedEvents.stream().filter(event -> event != replacement).findFirst().orElseThrow();
    Assert.assertTrue(replacement.getOnCommittedHooks().contains(sourceCommitHook));
    Assert.assertFalse(remainingTarget.getOnCommittedHooks().contains(sourceCommitHook));
    final PipeCompactedTsFileInsertionEvent.CommitBarrier secondCommitBarrier =
        replacement.getCommitBarriers().stream()
            .filter(barrier -> barrier != firstCommitBarrier)
            .findFirst()
            .orElseThrow();

    try {
      replacement.decreaseReferenceCount("test", true);
      Assert.assertFalse(firstCommitBarrier.isCommitted());
      Assert.assertFalse(secondCommitBarrier.isCommitted());

      remainingTarget.decreaseReferenceCount("test", true);
      Assert.assertTrue(firstCommitBarrier.isCommitted());
      Assert.assertTrue(secondCommitBarrier.isCommitted());
    } finally {
      if (!replacement.isReleased()) {
        replacement.clearReferenceCount("test");
      }
      if (!remainingTarget.isReleased()) {
        remainingTarget.clearReferenceCount("test");
      }
    }
  }

  @Test
  public void testEmitCompactionResultKeepsSourcesWithoutSurvivingTargets() throws Exception {
    final File sourceFile = newTsFile("source.tsfile");
    final TsFileResource deletedTarget =
        new TsFileResource(new File(sourceFile.getParentFile(), "unused.inner"));
    deletedTarget.forceMarkDeleted();
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    for (final List<TsFileResource> targets :
        Arrays.asList(
            Collections.<TsFileResource>emptyList(), Collections.singletonList(deletedTarget))) {
      final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
      final PipeCompactionManager compactionManager = createCompactionManager(queue);
      final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);
      queue.offer(sourceEvent);

      compactionManager.emitResult(
          "root.db",
          "1",
          0,
          Collections.singletonList(new TsFileResource(sourceFile)),
          Collections.emptyList(),
          targets);

      Assert.assertSame(sourceEvent, queue.directPoll());
      Assert.assertNull(queue.directPoll());
      Assert.assertTrue(sourceEvent.isShouldReportOnCommit());
      verify(sourceEvent, never()).decreaseReferenceCount(anyString(), anyBoolean());
    }
  }

  @Test
  public void testReplaceOnlyRemovesEventsForCompactionSourceFiles() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final File targetFile = newTsFile("target.tsfile");
    final File unrelatedFile = newTsFile("unrelated.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);
    final PipeTsFileInsertionEvent unrelatedEvent = createEvent(unrelatedFile, committerKey, 2L);

    queue.offer(sourceEvent);
    queue.offer(unrelatedEvent);
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(targetFile)));

    final Event replacement = queue.directPoll();
    Assert.assertTrue(replacement instanceof PipeCompactedTsFileInsertionEvent);
    Assert.assertEquals(
        targetFile.getAbsoluteFile(),
        ((PipeCompactedTsFileInsertionEvent) replacement).getSourceTsFile().getAbsoluteFile());
    ((PipeCompactedTsFileInsertionEvent) replacement)
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
    Assert.assertSame(unrelatedEvent, queue.directPoll());
    Assert.assertNull(queue.directPoll());
    verify(sourceEvent)
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
    verify(unrelatedEvent, never()).decreaseReferenceCount(anyString(), anyBoolean());
  }

  @Test
  public void testReplaceDoesNotMatchUnrelatedEventsByCount() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final File targetFile = newTsFile("target.tsfile");
    final PipeTsFileInsertionEvent unrelatedEvent =
        createEvent(newTsFile("unrelated.tsfile"), committerKey, 1L);

    queue.offer(unrelatedEvent);
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(targetFile)));

    Assert.assertSame(unrelatedEvent, queue.directPoll());
    verify(unrelatedEvent, never()).decreaseReferenceCount(anyString(), anyBoolean());
  }

  @Test
  public void testReplaceRestoresSourcesWhenTargetReferenceCannotBeIncreased() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final File targetFile0 = newTsFile("target0.tsfile");
    final File targetFile1 = newTsFile("missing-target.tsfile");
    Assert.assertTrue(targetFile1.delete());
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);
    queue.offer(sourceEvent);

    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Arrays.asList(new TsFileResource(targetFile0), new TsFileResource(targetFile1)));

    Assert.assertSame(sourceEvent, queue.directPoll());
    Assert.assertNull(queue.directPoll());
    Assert.assertFalse(
        PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(targetFile0, "pipe_1").exists());
    verify(sourceEvent, never())
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
  }

  @Test
  public void testReplaceKeepsCompactedEventsAtTheOldestQueuePosition() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile0 = newTsFile("source0.tsfile");
    final File sourceFile1 = newTsFile("source1.tsfile");
    final File laterFile = newTsFile("later.tsfile");
    final File targetFile0 = newTsFile("target0.tsfile");
    final File targetFile1 = newTsFile("target1.tsfile");
    final PipeTsFileInsertionEvent sourceEvent0 = createEvent(sourceFile0, committerKey, 1L);
    final PipeTsFileInsertionEvent sourceEvent1 = createEvent(sourceFile1, committerKey, 2L);
    final PipeTsFileInsertionEvent laterEvent = createEvent(laterFile, committerKey, 3L);

    queue.offer(sourceEvent0);
    queue.offer(sourceEvent1);
    queue.offer(laterEvent);
    queue.replace(
        "1",
        new HashSet<>(
            Arrays.asList(new TsFileResource(sourceFile0), new TsFileResource(sourceFile1))),
        Arrays.asList(new TsFileResource(targetFile0), new TsFileResource(targetFile1)));

    final List<Event> queuedEvents = new ArrayList<>();
    queue.forEach(queuedEvents::add);
    Assert.assertEquals(3, queuedEvents.size());
    Assert.assertSame(laterEvent, queuedEvents.get(2));
    final PipeTsFileInsertionEvent compactedEvent0 = (PipeTsFileInsertionEvent) queuedEvents.get(0);
    final PipeTsFileInsertionEvent compactedEvent1 = (PipeTsFileInsertionEvent) queuedEvents.get(1);
    Assert.assertTrue(compactedEvent1 instanceof PipeCompactedTsFileInsertionEvent);
    Assert.assertTrue(compactedEvent0 instanceof PipeCompactedTsFileInsertionEvent);
    Assert.assertEquals(
        targetFile1.getAbsoluteFile(), compactedEvent1.getSourceTsFile().getAbsoluteFile());
    Assert.assertEquals(
        targetFile0.getAbsoluteFile(), compactedEvent0.getSourceTsFile().getAbsoluteFile());
    compactedEvent1.decreaseReferenceCount(
        PipeRealtimePriorityBlockingQueue.class.getName(), false);
    compactedEvent0.decreaseReferenceCount(
        PipeRealtimePriorityBlockingQueue.class.getName(), false);
  }

  @Test
  public void testReplaceLeavesNonHeadSourceEventsQueuedToPreserveOrder() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final PipeTsFileInsertionEvent olderEvent =
        createEvent(newTsFile("older.tsfile"), committerKey, 1L);
    final File sourceFile = newTsFile("source.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 2L);
    final PipeTsFileInsertionEvent laterEvent =
        createEvent(newTsFile("later.tsfile"), committerKey, 3L);

    queue.offer(olderEvent);
    queue.offer(sourceEvent);
    queue.offer(laterEvent);
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(newTsFile("target.tsfile"))));

    final List<Event> queuedEvents = new ArrayList<>();
    queue.forEach(queuedEvents::add);
    Assert.assertEquals(3, queuedEvents.size());
    Assert.assertSame(olderEvent, queuedEvents.get(0));
    Assert.assertSame(sourceEvent, queuedEvents.get(1));
    Assert.assertSame(laterEvent, queuedEvents.get(2));
    verify(sourceEvent, never())
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
  }

  @Test
  public void testEarlierEventFromAnotherPipeDoesNotBlockReplacement() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final PipeTsFileInsertionEvent otherPipeEvent =
        createEvent(newTsFile("other-pipe.tsfile"), new CommitterKey("otherPipe", 1L, 1, 0), 1L);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 2L);

    queue.offer(otherPipeEvent);
    queue.offer(sourceEvent);
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(newTsFile("target.tsfile"))));

    final List<Event> queuedEvents = new ArrayList<>();
    queue.forEach(queuedEvents::add);
    Assert.assertEquals(2, queuedEvents.size());
    Assert.assertTrue(queuedEvents.get(0) instanceof PipeCompactedTsFileInsertionEvent);
    Assert.assertSame(otherPipeEvent, queuedEvents.get(1));
    verify(sourceEvent)
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
  }

  @Test
  public void testCascadedReplacementPreservesAllCommitIds() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile0 = newTsFile("source0.tsfile");
    final File sourceFile1 = newTsFile("source1.tsfile");
    final File firstTargetFile = newTsFile("first-target.tsfile");
    final File secondTargetFile = newTsFile("second-target.tsfile");
    final PipeTsFileInsertionEvent sourceEvent0 = createEvent(sourceFile0, committerKey, 1L);
    final PipeTsFileInsertionEvent sourceEvent1 = createEvent(sourceFile1, committerKey, 2L);

    try {
      queue.offer(sourceEvent0);
      queue.offer(sourceEvent1);
      queue.replace(
          "1",
          new HashSet<>(
              Arrays.asList(new TsFileResource(sourceFile0), new TsFileResource(sourceFile1))),
          Collections.singletonList(new TsFileResource(firstTargetFile)));
      Assert.assertTrue(queue.peek() instanceof PipeCompactedTsFileInsertionEvent);

      queue.replace(
          "1",
          Collections.singleton(new TsFileResource(firstTargetFile)),
          Collections.singletonList(new TsFileResource(secondTargetFile)));

      final Event queuedEvent = queue.directPoll();
      Assert.assertTrue(queuedEvent instanceof PipeCompactedTsFileInsertionEvent);
      final PipeCompactedTsFileInsertionEvent compactedEvent =
          (PipeCompactedTsFileInsertionEvent) queuedEvent;
      Assert.assertEquals(Arrays.asList(1L, 2L), compactedEvent.getCommitIds());
      Assert.assertEquals(2L, compactedEvent.getCommitId());
      Assert.assertEquals(
          secondTargetFile.getAbsoluteFile(), compactedEvent.getSourceTsFile().getAbsoluteFile());
      compactedEvent.decreaseReferenceCount(
          PipeRealtimePriorityBlockingQueue.class.getName(), false);
      Assert.assertNull(queue.directPoll());
    } finally {
      queue.discardAllEvents();
    }
  }

  @Test
  public void testPollIsNotBlockedWhileReplacementEventsArePinned() throws Exception {
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final PipeTsFileInsertionEvent event = createEvent(sourceFile, committerKey, 1L);
    final CountDownLatch replacementReferencesStarting = new CountDownLatch(1);
    final CountDownLatch allowReplacementReferences = new CountDownLatch(1);
    final CountDownLatch pollAttempting = new CountDownLatch(1);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final File targetFile = newTsFile("target.tsfile");
    final PipeRealtimePriorityBlockingQueue queue =
        new PipeRealtimePriorityBlockingQueue(true) {
          @Override
          boolean increaseReplacementEventReferences(
              final List<PipeTsFileInsertionEvent> replacementEvents) {
            replacementReferencesStarting.countDown();
            try {
              Assert.assertTrue(allowReplacementReferences.await(5, TimeUnit.SECONDS));
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(e);
            }
            return super.increaseReplacementEventReferences(replacementEvents);
          }
        };
    Event polledEvent = null;

    try {
      queue.offer(event);

      final Future<?> replacementFuture =
          executor.submit(
              () ->
                  queue.replace(
                      "1",
                      Collections.singleton(new TsFileResource(sourceFile)),
                      Collections.singletonList(new TsFileResource(targetFile))));
      Assert.assertTrue(replacementReferencesStarting.await(5, TimeUnit.SECONDS));
      final Future<Event> pollFuture =
          executor.submit(
              () -> {
                pollAttempting.countDown();
                return queue.directPoll();
              });
      Assert.assertTrue(pollAttempting.await(5, TimeUnit.SECONDS));
      polledEvent = pollFuture.get(5, TimeUnit.SECONDS);
      Assert.assertSame(event, polledEvent);

      allowReplacementReferences.countDown();
      replacementFuture.get(5, TimeUnit.SECONDS);
      Assert.assertNull(queue.directPoll());
      verify(event, never())
          .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
      Assert.assertFalse(
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(targetFile, "pipe_1")
              .exists());
    } finally {
      allowReplacementReferences.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      if (polledEvent != null) {
        event.decreaseReferenceCount("test", false);
      }
      queue.discardAllEvents();
    }
  }

  @Test
  public void testReplaceIsDisabledByDefault() throws Exception {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue();
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final File sourceFile = newTsFile("source.tsfile");
    final File targetFile = newTsFile("target.tsfile");
    final PipeTsFileInsertionEvent sourceEvent = createEvent(sourceFile, committerKey, 1L);

    queue.offer(sourceEvent);
    queue.replace(
        "1",
        Collections.singleton(new TsFileResource(sourceFile)),
        Collections.singletonList(new TsFileResource(targetFile)));

    Assert.assertSame(sourceEvent, queue.directPoll());
    Assert.assertNull(queue.directPoll());
    verify(sourceEvent, never())
        .decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
  }

  @Test
  public void testCompactionDisabledDoesNotGateTsFilePolling() throws Exception {
    final int maxWaitingTsFiles =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize();
    final AtomicInteger counter = new AtomicInteger(maxWaitingTsFiles);
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(false);
    final PipeTsFileInsertionEvent event =
        createEvent(newTsFile("source.tsfile"), new CommitterKey("pipe", 1L, 1, 0), 1L);
    queue.setOfferTsFileCounter(counter);
    queue.enableTsFileStartupReservation();

    Assert.assertTrue(queue.offer(event));
    Assert.assertSame(event, queue.directPoll());
    Assert.assertEquals(maxWaitingTsFiles, counter.get());
  }

  private PipeCompactionManager createCompactionManager(
      final PipeRealtimePriorityBlockingQueue queue) {
    final PipeSinkSubtaskLifeCycle lifeCycle = Mockito.mock(PipeSinkSubtaskLifeCycle.class);
    doReturn(queue).when(lifeCycle).getPendingQueue();
    final PipeCompactionManager compactionManager = new PipeCompactionManager();
    compactionManager.registerPipeConnectorSubtaskLifeCycle(lifeCycle);
    return compactionManager;
  }

  private PipeTsFileInsertionEvent createEvent(
      final File file, final CommitterKey committerKey, final long commitId) {
    final PipeTsFileInsertionEvent event =
        Mockito.spy(
            new PipeTsFileInsertionEvent(false, "root.db", new TsFileResource(file), false));
    event.setCommitterKeyAndCommitId(committerKey, commitId);
    doReturn(true).when(event).decreaseReferenceCount(anyString(), anyBoolean());
    return event;
  }

  private File newTsFile(final String name) throws Exception {
    final File sequenceDir = new File(temporaryFolder.getRoot(), "sequence/1/0");
    Assert.assertTrue(sequenceDir.mkdirs() || sequenceDir.isDirectory());
    final File tsFile = new File(sequenceDir, name);
    Assert.assertTrue(tsFile.createNewFile());
    return tsFile;
  }
}
