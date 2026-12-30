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

package org.apache.iotdb.db.pipe.agent.task.subtask.processor;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.processor.donothing.DoNothingProcessor;
import org.apache.iotdb.commons.pipe.agent.task.connection.EventSupplier;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.execution.PipeSubtaskExecutor;
import org.apache.iotdb.commons.pipe.agent.task.execution.PipeSubtaskScheduler;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeProcessorOutputRateLimiter;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager.TsFileParserMemoryReservation;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.pipe.api.collector.EventCollector;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.TsFileGeneratorUtils;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

public class PipeProcessorSubtaskExecutionGuardTest {

  @Test
  public void testStopAndImmediateRestartInvalidateCurrentInvocation() {
    final PipeProcessorSubtaskExecutionGuard executionGuard =
        new PipeProcessorSubtaskExecutionGuard();

    executionGuard.start();
    executionGuard.enter();
    executionGuard.check();

    executionGuard.stop();
    executionGuard.start();
    Assert.assertThrows(PipeProcessorSubtaskYieldException.class, executionGuard::check);

    executionGuard.exit();
    executionGuard.enter();
    executionGuard.check();
    executionGuard.exit();
  }

  @Test
  public void testOutputRateLimitYieldDoesNotAssignCommitIdOrReleaseEvent() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    final String pipeName = "collectorRateLimitStop";
    final long creationTime = System.nanoTime();
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final PipeEventCollector collector =
        new PipeEventCollector(pendingQueue, creationTime, 1, 1, pipeName, false, false, 1, false);
    final PipeProcessorSubtaskExecutionGuard executionGuard =
        new PipeProcessorSubtaskExecutionGuard();
    final List<IMeasurementSchema> schemaList =
        Collections.singletonList(new MeasurementSchema("s1", TSDataType.INT64));
    final Tablet tablet = new Tablet("root.db.d1", schemaList, 1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("s1", 0, 1L);
    final PipeTsFileInsertionEvent sourceTsFileEvent =
        new PipeTsFileInsertionEvent(
            false, "root.db", new TsFileResource(new File("source.tsfile")), false);
    final PipeRawTabletInsertionEvent stoppedEvent =
        new PipeRawTabletInsertionEvent(
            false,
            "root.db",
            "db",
            "root.db",
            tablet,
            false,
            pipeName,
            creationTime,
            null,
            sourceTsFileEvent,
            false);
    try {
      config.setRateLimiterHotReloadCheckIntervalMs(10);
      Assert.assertTrue(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName, creationTime, 1, 1, new Object(), () -> true));
      collector.setProcessorExecutionGuard(executionGuard);
      Assert.assertTrue(stoppedEvent.increaseReferenceCount(getClass().getName()));

      executionGuard.start();
      executionGuard.enter();
      final PipeProcessorSubtaskYieldException yield;
      try {
        yield =
            Assert.assertThrows(
                PipeProcessorSubtaskYieldException.class, () -> collector.collect(stoppedEvent));
      } finally {
        executionGuard.exit();
      }
      Assert.assertEquals(
          PipeProcessorSubtaskYieldException.Reason.OUTPUT_RATE_LIMIT, yield.getReason());
      executionGuard.stop();
      collector.cancelProcessorOutputRateLimitRequest();
      Assert.assertNull(stoppedEvent.getCommitterKey());
      Assert.assertFalse(stoppedEvent.isReleased());
      Assert.assertEquals(1, stoppedEvent.getReferenceCount());
      Assert.assertEquals(0, pendingQueue.size());
    } finally {
      executionGuard.stop();
      pendingQueue.discardAllEvents();
      if (stoppedEvent.getReferenceCount() > 0) {
        stoppedEvent.clearReferenceCount(getClass().getName());
      }
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }

  @Test
  public void testOutputRateLimitRetryUsesPendingRequestWaitTime() {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    final String pipeName = "rateLimitRetryDelay";
    final long creationTime = System.nanoTime();
    final long rateLimitBytesPerSecond = 1L << 20;
    final Object firstRegion = new Object();
    final UnboundedBlockingPendingQueue<Event> outputQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final PipeEventCollector collector =
        new PipeEventCollector(
            outputQueue, creationTime, 0, 0, pipeName, true, false, rateLimitBytesPerSecond, false);
    final ParserSubtask subtask =
        new ParserSubtask(pipeName, () -> null, new DoNothingProcessor(), creationTime, collector);

    try {
      config.setRateLimiterHotReloadCheckIntervalMs(1000);
      Assert.assertTrue(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName,
              creationTime,
              rateLimitBytesPerSecond,
              rateLimitBytesPerSecond,
              firstRegion,
              () -> true));
      Assert.assertFalse(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName,
              creationTime,
              rateLimitBytesPerSecond,
              rateLimitBytesPerSecond / 4,
              collector,
              () -> true));

      subtask.onProcessorOutputRateLimitYield();
      final long retryDelayInNanos = subtask.getOutputRateLimitRetryDelayInNanos();
      Assert.assertTrue(retryDelayInNanos > 0);
      Assert.assertTrue(retryDelayInNanos < TimeUnit.MILLISECONDS.toNanos(500));
    } finally {
      subtask.close();
      outputQueue.discardAllEvents();
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }

  @Test
  public void testRateLimitResumesAtPendingTabletAndCommitsInOrder() throws Exception {
    final String pipeName = "rateLimitResume";
    final long creationTime = 1;
    final long rate = 1L << 30;
    final Object otherRegion = new Object();
    final UnboundedBlockingPendingQueue<Event> queue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter()) {
          @Override
          public boolean offer(final Event event) {
            final boolean offered = super.offer(event);
            if (size() == 1) {
              // Put another region ahead of the second tablet without relying on wall-clock timing.
              Assert.assertFalse(
                  PipeProcessorOutputRateLimiter.tryAcquire(
                      pipeName, creationTime, rate, 2 * rate, otherRegion, () -> true));
            }
            return offered;
          }
        };
    final File tempDir = Files.createTempDirectory("pipeRateLimitResume").toFile();
    final PipeTaskMeta meta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1);
    final PipeTsFileInsertionEvent event =
        createEvent(tempDir, "resume.tsfile", pipeName, creationTime, meta, 2);
    event.setTsFileParser("scan");
    final AtomicReference<Event> supplied = new AtomicReference<>(event);
    final PipeEventCollector collector =
        new PipeEventCollector(queue, creationTime, 0, 0, pipeName, true, false, rate, false);
    final PipeProcessorSubtask subtask =
        new ParserSubtask(
            pipeName,
            () -> supplied.getAndSet(null),
            new DoNothingProcessor(),
            creationTime,
            collector);
    final AtomicInteger transferred = new AtomicInteger();
    event.addOnTransferredHook(transferred::incrementAndGet);
    // Initializing the DataNode task agent also initializes the event commit manager.
    PipeDataNodeAgent.task();
    final PipeEventCommitManager commits = PipeEventCommitManager.getInstance();
    commits.register(pipeName, creationTime, 0, "test");
    try {
      Assert.assertTrue(event.increaseReferenceCount(getClass().getName()));
      subtask.allowSubmittingSelf();
      Assert.assertEquals(
          PipeProcessorSubtaskYieldException.Reason.OUTPUT_RATE_LIMIT,
          Assert.assertThrows(PipeProcessorSubtaskYieldException.class, subtask::call).getReason());
      Assert.assertEquals(1, queue.size());
      final PipeRawTabletInsertionEvent first = (PipeRawTabletInsertionEvent) queue.peek();
      Assert.assertEquals("root.testsg.d0", first.getDeviceId());
      Assert.assertEquals(1, first.getCommitId());
      Assert.assertFalse(event.isReleased());

      Assert.assertTrue(subtask.disallowSubmittingSelf());
      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, otherRegion);
      subtask.allowSubmittingSelf();
      Assert.assertTrue(subtask.call());
      Assert.assertTrue(event.isReleased());
      Assert.assertEquals(2, collector.getCollectInvocationCount());
      Assert.assertEquals(2, queue.size());
      Assert.assertSame(first, queue.peek());
      final PipeRawTabletInsertionEvent second = (PipeRawTabletInsertionEvent) queue.peekLast();
      Assert.assertEquals("root.testsg.d1", second.getDeviceId());
      Assert.assertEquals(2, second.getCommitId());

      // A sink can finish the last tablet first. The earlier commit must still gate progress.
      Assert.assertTrue(second.decreaseReferenceCount(getClass().getName(), true));
      Assert.assertEquals(MinimumProgressIndex.INSTANCE, meta.getProgressIndex());
      Assert.assertEquals(0, transferred.get());
      Assert.assertTrue(first.decreaseReferenceCount(getClass().getName(), true));
      Assert.assertEquals(new SimpleProgressIndex(1, 2), meta.getProgressIndex());
      Assert.assertEquals(1, transferred.get());
    } finally {
      subtask.disallowSubmittingSelf();
      subtask.close();
      queue.discardAllEvents();
      event.close();
      commits.clear(pipeName, creationTime);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testRealtimeTabletDoesNotWaitForProcessorOutputRateLimit() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    final String pipeName = "realtimeBypassesProcessorOutputRateLimit";
    final long creationTime = System.nanoTime();
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final PipeEventCollector collector =
        new PipeEventCollector(pendingQueue, creationTime, 1, 1, pipeName, false, false, 1, false);
    final PipeProcessorSubtaskExecutionGuard executionGuard =
        new PipeProcessorSubtaskExecutionGuard();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final List<IMeasurementSchema> schemaList =
        Collections.singletonList(new MeasurementSchema("s1", TSDataType.INT64));
    final Tablet tablet = new Tablet("root.db.d1", schemaList, 1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("s1", 0, 1L);
    final PipeRawTabletInsertionEvent realtimeEvent =
        new PipeRawTabletInsertionEvent(
            false,
            "root.db",
            "db",
            "root.db",
            tablet,
            false,
            pipeName,
            creationTime,
            null,
            null,
            false);
    final Thread collectorThread =
        new Thread(
            () -> {
              executionGuard.enter();
              try {
                collector.collect(realtimeEvent);
              } catch (final Throwable e) {
                failure.set(e);
              } finally {
                executionGuard.exit();
              }
            });

    try {
      config.setRateLimiterHotReloadCheckIntervalMs(10);
      Assert.assertTrue(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName, creationTime, 1, 1, new Object(), () -> true));
      collector.setProcessorExecutionGuard(executionGuard);
      executionGuard.start();
      collectorThread.start();
      collectorThread.join(100);
      executionGuard.stop();
      collectorThread.join(TimeUnit.SECONDS.toMillis(1));

      Assert.assertFalse(collectorThread.isAlive());
      Assert.assertNull(failure.get());
      Assert.assertEquals(1, pendingQueue.size());
    } finally {
      executionGuard.stop();
      pendingQueue.discardAllEvents();
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }

  @Test(timeout = 60000)
  public void testParserAdmissionYieldsWithoutBlockingAndResumes() throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
    final long originalParserMemoryInBytes = commonConfig.getPipeTsFileParserMemory();
    final int originalGlobalLimit = commonConfig.getPipeTsFileParserInFlightMaxNum();
    final int originalPerPipeRegionLimit =
        commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion();
    final TsFileParserMemoryReservation blockerReservation = new TsFileParserMemoryReservation();
    final TsFileParserMemoryReservation competitorReservation = new TsFileParserMemoryReservation();

    final File tempDir = Files.createTempDirectory("pipeProcessorAdmissionYield").toFile();
    PipeTsFileInsertionEvent event = null;
    boolean isBlockerReserved = false;
    boolean isCompetitorReserved = false;
    try {
      commonConfig.setPipeTsFileParserMemory(1);
      commonConfig.setPipeTsFileParserInFlightMaxNum(1);
      commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
      isBlockerReserved =
          memoryManager.tryReserveTsFileParserMemory("blocker", 0, "0", blockerReservation);
      Assert.assertTrue(isBlockerReserved);

      event = createEvent(tempDir, "admission.tsfile", "admissionPipe");
      final PipeTsFileInsertionEvent eventToConsume = event;
      final PipeProcessorSubtaskExecutionGuard executionGuard =
          new PipeProcessorSubtaskExecutionGuard();
      final AtomicInteger wakeUpCount = new AtomicInteger();
      executionGuard.setWorkerWakeUpCallback(wakeUpCount::incrementAndGet);
      executionGuard.start();
      wakeUpCount.set(0);
      executionGuard.enter();

      final long startTimeInNanos = System.nanoTime();
      final PipeProcessorSubtaskYieldException admissionYield =
          Assert.assertThrows(
              PipeProcessorSubtaskYieldException.class,
              () ->
                  eventToConsume.consumeTabletInsertionEventsWithRetry(
                      parsedEvent -> parsedEvent.clearReferenceCount(getClass().getName()),
                      "test",
                      executionGuard));
      Assert.assertEquals(
          PipeProcessorSubtaskYieldException.Reason.PARSER_NOT_ADMITTED,
          admissionYield.getReason());
      Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeInNanos) < 1000);
      Assert.assertTrue(event.isWaitingForTsFileParserMemory());
      executionGuard.exit();

      // A yielded invocation must keep its fair queue position and receive the release signal.
      memoryManager.releaseTsFileParserMemory("blocker", 0, "0");
      isBlockerReserved = false;
      Assert.assertEquals(1, wakeUpCount.get());
      Assert.assertFalse(event.isWaitingForTsFileParserMemory());
      executionGuard.stop();
      event.cancelTsFileParserMemoryReservationIfPending();
      isCompetitorReserved =
          memoryManager.tryReserveTsFileParserMemory("competitor", 0, "0", competitorReservation);
      Assert.assertTrue(isCompetitorReserved);
      memoryManager.releaseTsFileParserMemory("competitor", 0, "0");
      isCompetitorReserved = false;

      final AtomicInteger consumedTabletCount = new AtomicInteger(0);
      executionGuard.start();
      Assert.assertEquals(2, wakeUpCount.get());
      executionGuard.enter();
      event.consumeTabletInsertionEventsWithRetry(
          parsedEvent -> {
            consumedTabletCount.incrementAndGet();
            parsedEvent.clearReferenceCount(getClass().getName());
          },
          "test",
          executionGuard);
      executionGuard.exit();
      Assert.assertTrue(consumedTabletCount.get() > 0);
    } finally {
      if (event != null) {
        event.close();
      }
      memoryManager.cancelTsFileParserMemoryReservation("blocker", 0, "0", blockerReservation);
      memoryManager.cancelTsFileParserMemoryReservation(
          "competitor", 0, "0", competitorReservation);
      if (isBlockerReserved) {
        memoryManager.releaseTsFileParserMemory("blocker", 0, "0");
      }
      if (isCompetitorReserved) {
        memoryManager.releaseTsFileParserMemory("competitor", 0, "0");
      }
      commonConfig.setPipeTsFileParserMemory(originalParserMemoryInBytes);
      commonConfig.setPipeTsFileParserInFlightMaxNum(originalGlobalLimit);
      commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(originalPerPipeRegionLimit);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test(timeout = 120000)
  public void testCloseCancelsReservationEnqueuedByAWorkerInvocation() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final PipeMemoryManager manager = PipeDataNodeResourceManager.memory();
    final long originalParserMemory = config.getPipeTsFileParserMemory();
    final int originalGlobalLimit = config.getPipeTsFileParserInFlightMaxNum();
    final int originalRegionLimit = config.getPipeTsFileParserInFlightMaxNumPerPipeRegion();
    final File tempDir = Files.createTempDirectory("pipeProcessorCloseAdmission").toFile();
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final AtomicReference<Thread> closingThread = new AtomicReference<>();
    PipeTsFileInsertionEvent event = null;
    PipeProcessorSubtask subtask = null;
    boolean blockerReserved = false;
    try {
      config.setPipeTsFileParserMemory(1);
      config.setPipeTsFileParserInFlightMaxNum(1);
      config.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
      blockerReserved =
          manager.tryReserveTsFileParserMemory(
              "blocker", 0, "0", new TsFileParserMemoryReservation());
      Assert.assertTrue(blockerReserved);
      event = createEvent(tempDir, "close.tsfile", "closingPipe");
      Assert.assertTrue(event.increaseReferenceCount(getClass().getName()));
      final PipeTsFileInsertionEvent eventToClose = event;
      final AtomicReference<Event> suppliedEvent = new AtomicReference<>(event);
      final UnboundedBlockingPendingQueue<Event> outputQueue =
          new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
      subtask =
          new ParserSubtask(
              "closingPipe",
              () -> suppliedEvent.getAndSet(null),
              new DoNothingProcessor(),
              outputQueue);
      final PipeProcessorSubtaskWorker worker =
          new PipeProcessorSubtaskWorker(mock(ListeningExecutorService.class));
      worker.schedule(subtask);
      subtask.allowSubmittingSelf();
      final Field parserField = PipeTsFileInsertionEvent.class.getDeclaredField("eventParser");
      parserField.setAccessible(true);
      final Object parserMonitor = parserField.get(event);
      final Future<?> closing;
      synchronized (parserMonitor) {
        closing =
            executor.submit(
                () -> {
                  closingThread.set(Thread.currentThread());
                  eventToClose.close();
                });
        await()
            .atMost(30, TimeUnit.SECONDS)
            .until(
                () ->
                    closingThread.get() != null
                        && closingThread.get().getState() == Thread.State.BLOCKED);
        // Delay only the closer. This thread re-enters the monitor through the real worker,
        // subtask and collector, including both generation checks around admission. This models
        // close being descheduled just before acquiring eventParser, without bypassing parsing.
        Assert.assertTrue(worker.runSubtasks());
        Assert.assertNull(suppliedEvent.get());
        Assert.assertTrue(event.isWaitingForTsFileParserMemory());
        Assert.assertTrue(subtask.isWaitingForTsFileParserMemory());
        Assert.assertEquals(1, manager.getWaitingTsFileParserCount());
        Assert.assertTrue(outputQueue.isEmpty());
      }
      closing.get(30, TimeUnit.SECONDS);
      Assert.assertFalse(event.isWaitingForTsFileParserMemory());
      Assert.assertEquals(0, manager.getWaitingTsFileParserCount());
      Assert.assertEquals(1, manager.getReservedTsFileParserCount());
    } finally {
      executor.shutdownNow();
      try {
        Assert.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
      } finally {
        try {
          if (subtask != null) {
            subtask.disallowSubmittingSelf();
            subtask.close();
          }
        } finally {
          try {
            if (event != null) {
              event.close();
            }
          } finally {
            try {
              if (blockerReserved) {
                manager.releaseTsFileParserMemory("blocker", 0, "0");
              }
            } finally {
              config.setPipeTsFileParserMemory(originalParserMemory);
              config.setPipeTsFileParserInFlightMaxNum(originalGlobalLimit);
              config.setPipeTsFileParserInFlightMaxNumPerPipeRegion(originalRegionLimit);
              FileUtils.deleteFileOrDirectory(tempDir);
            }
          }
        }
      }
    }
  }

  @Test(timeout = 60000)
  public void testRealWorkerParserWaitAcrossStopStartAndDrop() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final PipeMemoryManager manager = PipeDataNodeResourceManager.memory();
    final long originalParserMemory = config.getPipeTsFileParserMemory();
    final int originalGlobalLimit = config.getPipeTsFileParserInFlightMaxNum();
    final int originalRegionLimit = config.getPipeTsFileParserInFlightMaxNumPerPipeRegion();
    final File tempDir = Files.createTempDirectory("pipeProcessorWorkerLifecycle").toFile();
    final AtomicReference<Event> suppliedEvent = new AtomicReference<>();
    final UnboundedBlockingPendingQueue<Event> outputQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final AtomicInteger processorCalls = new AtomicInteger();
    final DoNothingProcessor processor =
        new DoNothingProcessor() {
          @Override
          public void process(final TsFileInsertionEvent event, final EventCollector collector)
              throws IOException {
            processorCalls.incrementAndGet();
            super.process(event, collector);
          }
        };
    final PipeProcessorSubtask subtask =
        new ParserSubtask(
            "lifecyclePipe", () -> suppliedEvent.getAndSet(null), processor, outputQueue);
    final PipeProcessorSubtaskWorker worker =
        new PipeProcessorSubtaskWorker(mock(ListeningExecutorService.class));
    PipeTsFileInsertionEvent first = null;
    PipeTsFileInsertionEvent dropped = null;
    boolean blockerReserved = false;
    try {
      config.setPipeTsFileParserMemory(1);
      config.setPipeTsFileParserInFlightMaxNum(1);
      config.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
      blockerReserved =
          manager.tryReserveTsFileParserMemory(
              "blocker", 0, "0", new TsFileParserMemoryReservation());
      Assert.assertTrue(blockerReserved);
      first = createEvent(tempDir, "resume.tsfile", "lifecyclePipe");
      Assert.assertTrue(first.increaseReferenceCount(getClass().getName()));
      suppliedEvent.set(first);
      worker.schedule(subtask);
      subtask.allowSubmittingSelf();

      Assert.assertTrue(worker.runSubtasks());
      Assert.assertTrue(subtask.isWaitingForTsFileParserMemory());
      Assert.assertTrue(worker.runSubtasks());
      Assert.assertEquals(1, processorCalls.get());
      Assert.assertTrue(subtask.disallowSubmittingSelf());
      Assert.assertFalse(first.isWaitingForTsFileParserMemory());
      Assert.assertEquals(0, manager.getWaitingTsFileParserCount());
      subtask.allowSubmittingSelf();
      Assert.assertTrue(worker.runSubtasks());
      Assert.assertTrue(subtask.isWaitingForTsFileParserMemory());
      Assert.assertEquals(2, processorCalls.get());
      Assert.assertTrue(outputQueue.isEmpty());

      manager.releaseTsFileParserMemory("blocker", 0, "0");
      blockerReserved = false;
      Assert.assertFalse(subtask.isWaitingForTsFileParserMemory());
      Assert.assertFalse(worker.runSubtasks());
      Assert.assertEquals(3, processorCalls.get());
      Assert.assertTrue(first.isReleased());
      Assert.assertTrue(outputQueue.getTabletInsertionEventCount() > 0);
      Assert.assertEquals(0, manager.getWaitingTsFileParserCount());
      Assert.assertEquals(0, manager.getReservedTsFileParserCount());
      int rowCount = 0;
      Event tablet;
      while ((tablet = outputQueue.directPoll()) != null) {
        Assert.assertTrue(tablet instanceof PipeRawTabletInsertionEvent);
        rowCount += ((PipeRawTabletInsertionEvent) tablet).convertToTablet().getRowSize();
        ((PipeRawTabletInsertionEvent) tablet).clearReferenceCount(getClass().getName());
      }
      Assert.assertEquals(10, rowCount);

      blockerReserved =
          manager.tryReserveTsFileParserMemory(
              "blocker", 0, "0", new TsFileParserMemoryReservation());
      Assert.assertTrue(blockerReserved);
      dropped = createEvent(tempDir, "drop.tsfile", "lifecyclePipe");
      Assert.assertTrue(dropped.increaseReferenceCount(getClass().getName()));
      suppliedEvent.set(dropped);
      Assert.assertTrue(worker.runSubtasks());
      Assert.assertTrue(subtask.isWaitingForTsFileParserMemory());
      Assert.assertTrue(subtask.disallowSubmittingSelf());
      subtask.close();
      Assert.assertTrue(dropped.isReleased());
      Assert.assertFalse(dropped.isWaitingForTsFileParserMemory());
      Assert.assertEquals(0, manager.getWaitingTsFileParserCount());
      Assert.assertEquals(1, manager.getReservedTsFileParserCount());
      Assert.assertTrue(worker.runSubtasks());
      Assert.assertEquals(4, processorCalls.get());
    } finally {
      subtask.disallowSubmittingSelf();
      subtask.close();
      if (first != null) {
        if (!first.isReleased()) {
          first.clearReferenceCount(getClass().getName());
        }
        first.close();
      }
      if (dropped != null) {
        if (!dropped.isReleased()) {
          dropped.clearReferenceCount(getClass().getName());
        }
        dropped.close();
      }
      outputQueue.discardAllEvents();
      if (blockerReserved) {
        manager.releaseTsFileParserMemory("blocker", 0, "0");
      }
      config.setPipeTsFileParserMemory(originalParserMemory);
      config.setPipeTsFileParserInFlightMaxNum(originalGlobalLimit);
      config.setPipeTsFileParserInFlightMaxNumPerPipeRegion(originalRegionLimit);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  private static final class ParserSubtask extends PipeProcessorSubtask {
    private ParserSubtask(
        final String pipeName,
        final EventSupplier supplier,
        final DoNothingProcessor processor,
        final UnboundedBlockingPendingQueue<Event> outputQueue) {
      this(
          pipeName,
          supplier,
          processor,
          0,
          new PipeEventCollector(outputQueue, 0, 0, 0, true, false, false));
    }

    private ParserSubtask(
        final String pipeName,
        final EventSupplier supplier,
        final DoNothingProcessor processor,
        final long creationTime,
        final PipeEventCollector collector) {
      super(pipeName, pipeName, creationTime, 0, supplier, processor, collector);
      // Use the production scheduler without creating the process-wide worker thread pool.
      subtaskScheduler = new PipeSubtaskScheduler(mock(PipeSubtaskExecutor.class));
    }
  }

  @Test(timeout = 60000)
  public void testPauseAfterTabletResumesWithoutDuplicateConsumption() throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final long originalParserMemoryInBytes = commonConfig.getPipeTsFileParserMemory();
    final int originalGlobalLimit = commonConfig.getPipeTsFileParserInFlightMaxNum();
    final int originalPerPipeRegionLimit =
        commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion();
    final File tempDir = Files.createTempDirectory("pipeProcessorPauseResume").toFile();
    final PipeTsFileInsertionEvent event = createEvent(tempDir, "resume.tsfile", "resumePipe");
    final PipeProcessorSubtaskExecutionGuard executionGuard =
        new PipeProcessorSubtaskExecutionGuard();
    final AtomicInteger consumedTabletCount = new AtomicInteger(0);
    final AtomicReference<Object> firstTablet = new AtomicReference<>();

    try {
      commonConfig.setPipeTsFileParserMemory(1);
      commonConfig.setPipeTsFileParserInFlightMaxNum(1);
      commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(1);
      executionGuard.start();
      executionGuard.enter();
      final PipeProcessorSubtaskYieldException pauseYield =
          Assert.assertThrows(
              PipeProcessorSubtaskYieldException.class,
              () ->
                  event.consumeTabletInsertionEventsWithRetry(
                      parsedEvent -> {
                        firstTablet.set(parsedEvent);
                        consumedTabletCount.incrementAndGet();
                        parsedEvent.clearReferenceCount(getClass().getName());
                        executionGuard.stop();
                      },
                      "test",
                      executionGuard));
      Assert.assertEquals(
          PipeProcessorSubtaskYieldException.Reason.PAUSE_REQUESTED, pauseYield.getReason());
      executionGuard.exit();

      executionGuard.start();
      executionGuard.enter();
      try {
        event.consumeTabletInsertionEventsWithRetry(
            parsedEvent -> {
              Assert.assertNotSame(firstTablet.get(), parsedEvent);
              consumedTabletCount.incrementAndGet();
              parsedEvent.clearReferenceCount(getClass().getName());
            },
            "test",
            executionGuard);
      } catch (final PipeProcessorSubtaskYieldException e) {
        Assert.fail("Unexpected yield reason: " + e.getReason());
      }
      executionGuard.exit();

      Assert.assertTrue(consumedTabletCount.get() > 0);
    } finally {
      event.close();
      commonConfig.setPipeTsFileParserMemory(originalParserMemoryInBytes);
      commonConfig.setPipeTsFileParserInFlightMaxNum(originalGlobalLimit);
      commonConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(originalPerPipeRegionLimit);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  private PipeTsFileInsertionEvent createEvent(
      final File tempDir, final String fileName, final String pipeName) throws Exception {
    return createEvent(tempDir, fileName, pipeName, 0, null, 1);
  }

  private PipeTsFileInsertionEvent createEvent(
      final File tempDir,
      final String fileName,
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta meta,
      final int deviceCount)
      throws Exception {
    final File dataDir = new File(tempDir, "sequence/root.testsg/0/0");
    Files.createDirectories(dataDir.toPath());
    final File tsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(
            new File(dataDir, fileName).getAbsolutePath(), deviceCount, 1, 10, 0, 100, 10, 10);
    final TsFileResource resource = new TsFileResource(tsFile);
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    resource.setProgressIndex(new SimpleProgressIndex(1, 2));
    for (int i = 0; i < deviceCount; ++i) {
      final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create("root.testsg.d" + i);
      resource.updateStartTime(deviceID, 0);
      resource.updateEndTime(deviceID, 9);
    }

    return new PipeTsFileInsertionEvent(
        false,
        "root",
        resource,
        null,
        false,
        false,
        false,
        null,
        pipeName,
        creationTime,
        meta,
        new PrefixTreePattern("root"),
        null,
        null,
        "root",
        null,
        true,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }
}
