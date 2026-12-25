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

package org.apache.iotdb.commons.pipe.agent.task;

import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.thrift.TException;
import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

public class PipeTaskAgentTest {

  private static final int TEST_REGION_ID = 17;

  @Test
  public void testFloatingMemoryUsageSurvivesDropUntilLateRelease() throws IllegalPathException {
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();

    agent.createPipeForTest(generatePipeMeta("pipe", 1L));
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 100L);
    Assert.assertEquals(100L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe"));
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe", 1L));

    agent.dropPipeForTest("pipe", 1L);
    Assert.assertEquals(100L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe"));
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe", 1L));

    agent.createPipeForTest(generatePipeMeta("pipe", 2L));
    agent.addFloatingMemoryUsageInByte("pipe", 2L, 20L);
    Assert.assertEquals(120L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(120L, agent.getFloatingMemoryUsageInByte("pipe"));
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe", 1L));
    Assert.assertEquals(20L, agent.getFloatingMemoryUsageInByte("pipe", 2L));

    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 100L);
    Assert.assertEquals(20L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(20L, agent.getFloatingMemoryUsageInByte("pipe"));
    Assert.assertEquals(0L, agent.getFloatingMemoryUsageInByte("pipe", 1L));
    Assert.assertEquals(20L, agent.getFloatingMemoryUsageInByte("pipe", 2L));

    agent.dropPipeForTest("pipe", 2L);
    agent.decreaseFloatingMemoryUsageInByte("pipe", 2L, 20L);
    Assert.assertEquals(0L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(0L, agent.getFloatingMemoryUsageInByte("pipe"));
  }

  @Test
  public void testZeroFloatingMemoryUsageCounterIsCleanedAfterDrop() throws Exception {
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();

    agent.createPipeForTest(generatePipeMeta("pipe", 1L));
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 100L);
    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 100L);

    Assert.assertTrue(
        getMapField(agent, "pipeNameWithCreationTime2FloatingMemoryUsageInByteMap").isEmpty());
    Assert.assertTrue(getMapField(agent, "pipeName2CreationTimeSetMap").isEmpty());

    agent.dropPipeForTest("pipe", 1L);

    Assert.assertTrue(
        getMapField(agent, "pipeNameWithCreationTime2FloatingMemoryUsageInByteMap").isEmpty());
    Assert.assertTrue(getMapField(agent, "pipeName2CreationTimeSetMap").isEmpty());
  }

  @Test
  public void testLateFloatingMemoryAcquisitionDoesNotConsumeOutstandingUsage() throws Exception {
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();
    agent.createPipeForTest(generatePipeMeta("pipe", 1L));
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 100L);
    agent.dropPipeForTest("pipe", 1L);

    // An assigner can retain a matched source across drop while other events still own memory.
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 20L);
    Assert.assertEquals(120L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(120L, agent.getFloatingMemoryUsageInByte("pipe"));
    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 20L);
    Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("pipe", 1L));
    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 100L);

    Assert.assertEquals(0L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertTrue(
        getMapField(agent, "pipeNameWithCreationTime2FloatingMemoryUsageInByteMap").isEmpty());
    Assert.assertTrue(getMapField(agent, "pipeName2CreationTimeSetMap").isEmpty());
  }

  @Test
  public void testLateFloatingMemoryAcquisitionAfterCounterCleanup() throws Exception {
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();
    agent.createPipeForTest(generatePipeMeta("pipe", 1L));
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 100L);
    agent.dropPipeForTest("pipe", 1L);
    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 100L);

    // Late acquisitions must also be tracked after the previous events released the last byte.
    agent.addFloatingMemoryUsageInByte("pipe", 1L, 20L);
    Assert.assertEquals(20L, agent.getAllFloatingMemoryUsageInByte());
    Assert.assertEquals(20L, agent.getFloatingMemoryUsageInByte("pipe"));
    Assert.assertEquals(20L, agent.getFloatingMemoryUsageInByte("pipe", 1L));
    agent.decreaseFloatingMemoryUsageInByte("pipe", 1L, 20L);

    Assert.assertTrue(
        getMapField(agent, "pipeNameWithCreationTime2FloatingMemoryUsageInByteMap").isEmpty());
    Assert.assertTrue(getMapField(agent, "pipeName2CreationTimeSetMap").isEmpty());
  }

  @Test
  public void testBatchFirstExecutionWaitDoesNotHoldWriteLockAndReportsFailure() throws Exception {
    assertFirstExecutionWaitDoesNotHoldWriteLockAndReportsFailure(false);
  }

  @Test
  public void testSingleFirstExecutionWaitDoesNotHoldWriteLockAndReportsFailure() throws Exception {
    assertFirstExecutionWaitDoesNotHoldWriteLockAndReportsFailure(true);
  }

  @Test
  public void testStartupWaitRollbackAcquiresWriteLockOutsidePipeExecutor() throws Exception {
    final AtomicBoolean startupWaitFailed = new AtomicBoolean();
    final AtomicReference<Thread> rollbackLockAcquisitionThread = new AtomicReference<>();
    final PipeTask waitingTask = Mockito.mock(PipeTask.class);
    Mockito.doAnswer(
            invocation -> {
              startupWaitFailed.set(true);
              throw new PipeException("failed to await first execution");
            })
        .when(waitingTask)
        .awaitFirstExecutionUntil(Mockito.anyLong());

    final AsyncWaitingPipeTaskAgent agent =
        new AsyncWaitingPipeTaskAgent(
            waitingTask, startupWaitFailed, rollbackLockAcquisitionThread);
    final PipeMeta pipeMeta = generatePipeMeta("rollbackOutsideExecutor", 1L);
    pipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.RUNNING);
    pipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(TEST_REGION_ID, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));

    try {
      Assert.assertEquals(1, agent.handlePipeMetaChanges(List.of(pipeMeta)).size());
      Assert.assertSame(Thread.currentThread(), rollbackLockAcquisitionThread.get());
    } finally {
      agent.shutdown();
    }
  }

  @Test
  public void testPipeStartRollsBackAllTasksWhenOneTaskFails() throws Exception {
    final PipeTask successfulTask = Mockito.mock(PipeTask.class);
    final PipeTask failedTask = Mockito.mock(PipeTask.class);
    final PipeException startFailure = new PipeException("failed to start the task");
    Mockito.doThrow(startFailure).when(failedTask).start();

    final DummyPipeTaskAgent agent = new OrderedPipeTaskAgent(successfulTask);
    final PipeMeta pipeMeta = generatePipeMeta("failedStartPipe", 1L);
    pipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.STOPPED);
    pipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(TEST_REGION_ID, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
    pipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(TEST_REGION_ID + 1, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
    agent.createPipeForTest(pipeMeta);
    agent.pipeTaskManager.addPipeTask(pipeMeta.getStaticMeta(), TEST_REGION_ID, successfulTask);
    agent.pipeTaskManager.addPipeTask(pipeMeta.getStaticMeta(), TEST_REGION_ID + 1, failedTask);

    Assert.assertSame(
        startFailure,
        Assert.assertThrows(
            PipeException.class, () -> agent.startPipeForTest("failedStartPipe", 1L)));

    Mockito.verify(successfulTask).start();
    Mockito.verify(failedTask).start();
    Mockito.verify(successfulTask).drop();
    Mockito.verify(failedTask).drop();
    Assert.assertNull(agent.pipeTaskManager.getPipeTask(pipeMeta.getStaticMeta(), TEST_REGION_ID));
    Assert.assertNull(
        agent.pipeTaskManager.getPipeTask(pipeMeta.getStaticMeta(), TEST_REGION_ID + 1));
    Assert.assertEquals(PipeStatus.STOPPED, pipeMeta.getRuntimeMeta().getStatus().get());
  }

  private void assertFirstExecutionWaitDoesNotHoldWriteLockAndReportsFailure(
      final boolean singlePipeMetaChange) throws Exception {
    final int previousDnConnectionTimeoutInMs =
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(300);
    final CountDownLatch firstExecutionWaitEntered = new CountDownLatch(1);
    final CountDownLatch allowFirstExecutionWaitToFinish = new CountDownLatch(1);
    final AtomicBoolean firstExecutionDeadlineIsFresh = new AtomicBoolean();
    final AtomicLong firstExecutionDeadlineRemainingInNanos = new AtomicLong();
    final PipeException waitFailure = new PipeException("failed to await first execution");
    final PipeTask waitingTask = Mockito.mock(PipeTask.class);
    Mockito.doAnswer(
            invocation -> {
              TimeUnit.MILLISECONDS.sleep(100);
              return null;
            })
        .when(waitingTask)
        .start();
    Mockito.doAnswer(
            invocation -> {
              final long deadlineNanos = invocation.getArgument(0);
              firstExecutionDeadlineIsFresh.set(deadlineNanos > System.nanoTime());
              firstExecutionDeadlineRemainingInNanos.set(deadlineNanos - System.nanoTime());
              firstExecutionWaitEntered.countDown();
              Assert.assertTrue(allowFirstExecutionWaitToFinish.await(10, TimeUnit.SECONDS));
              throw waitFailure;
            })
        .when(waitingTask)
        .awaitFirstExecutionUntil(Mockito.anyLong());

    final WaitingPipeTaskAgent agent = new WaitingPipeTaskAgent(waitingTask);
    final PipeMeta pipeMeta = generatePipeMeta("waitOutsideLock", 1L);
    pipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.RUNNING);
    pipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(TEST_REGION_ID, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<List<TPushPipeMetaRespExceptionMessage>> metaChange =
          executor.submit(
              () -> {
                if (!singlePipeMetaChange) {
                  return agent.handlePipeMetaChanges(List.of(pipeMeta));
                }
                final TPushPipeMetaRespExceptionMessage exceptionMessage =
                    agent.handleSinglePipeMetaChangesForTest(pipeMeta);
                return exceptionMessage == null ? List.of() : List.of(exceptionMessage);
              });
      Assert.assertTrue(firstExecutionWaitEntered.await(10, TimeUnit.SECONDS));
      Assert.assertTrue(agent.canAcquireReadLockForTest());
      Assert.assertTrue(firstExecutionDeadlineIsFresh.get());
      Assert.assertTrue(
          firstExecutionDeadlineRemainingInNanos.get() <= TimeUnit.MILLISECONDS.toNanos(50));

      allowFirstExecutionWaitToFinish.countDown();
      Assert.assertEquals(1, metaChange.get(10, TimeUnit.SECONDS).size());
      Mockito.verify(waitingTask).start();
    } finally {
      allowFirstExecutionWaitToFinish.countDown();
      executor.shutdownNow();
      CommonDescriptor.getInstance()
          .getConfig()
          .setDnConnectionTimeoutInMS(previousDnConnectionTimeoutInMs);
    }
  }

  @Test
  public void testFloatingMemoryIncrementIsNotLostDuringDropCleanup() throws Exception {
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();
    final PipeMeta pipeMeta = generatePipeMeta("concurrent-pipe", 1L);
    agent.createPipeForTest(pipeMeta);
    agent.addFloatingMemoryUsageInByte("concurrent-pipe", 1L, 100L);
    agent.decreaseFloatingMemoryUsageInByte("concurrent-pipe", 1L, 100L);

    final Field counterMapField =
        PipeTaskAgent.class.getDeclaredField(
            "pipeNameWithCreationTime2FloatingMemoryUsageInByteMap");
    counterMapField.setAccessible(true);
    @SuppressWarnings("unchecked")
    final Map<String, AtomicLong> originalCounterMap =
        (Map<String, AtomicLong>) counterMapField.get(agent);
    final BlockingFloatingMemoryMap blockingCounterMap =
        new BlockingFloatingMemoryMap(originalCounterMap, "concurrent-pipe_1");
    counterMapField.set(agent, blockingCounterMap);

    final AtomicReference<Throwable> backgroundFailure = new AtomicReference<>();
    final Thread increaseThread =
        new Thread(
            () ->
                runAndRecordFailure(
                    () -> agent.addFloatingMemoryUsageInByte("concurrent-pipe", 1L, 100L),
                    backgroundFailure));
    final Thread dropThread =
        new Thread(
            () ->
                runAndRecordFailure(
                    () -> agent.dropPipeForTest("concurrent-pipe", 1L), backgroundFailure));

    try {
      try {
        blockingCounterMap.pauseNextUpdate();
        increaseThread.start();
        Assert.assertTrue(blockingCounterMap.updatePaused.await(10, TimeUnit.SECONDS));
        dropThread.start();
        Assert.assertTrue(waitForDrop(agent, "concurrent-pipe", 1L));
      } finally {
        blockingCounterMap.resumeUpdate.countDown();
        increaseThread.join(TimeUnit.SECONDS.toMillis(10));
        dropThread.join(TimeUnit.SECONDS.toMillis(10));
      }

      Assert.assertFalse(increaseThread.isAlive());
      Assert.assertFalse(dropThread.isAlive());
      Assert.assertNull(backgroundFailure.get());
      Assert.assertEquals(100L, agent.getAllFloatingMemoryUsageInByte());
      Assert.assertEquals(100L, agent.getFloatingMemoryUsageInByte("concurrent-pipe"));

      agent.decreaseFloatingMemoryUsageInByte("concurrent-pipe", 1L, 100L);
      Assert.assertEquals(0L, agent.getAllFloatingMemoryUsageInByte());
      Assert.assertEquals(0L, agent.getFloatingMemoryUsageInByte("concurrent-pipe"));
    } finally {
      counterMapField.set(agent, originalCounterMap);
    }
  }

  @Test
  public void testPipeDropClearsSharedRuntimeState() throws Exception {
    assertPipeDropClearsSharedRuntimeState(false);
    assertPipeDropClearsSharedRuntimeState(true);
  }

  @Test
  public void testFailedPipeDropClearsOnlyItsRateLimiter() throws Exception {
    assertFailedPipeDropClearsOnlyItsRateLimiter(false);
    assertFailedPipeDropClearsOnlyItsRateLimiter(true);
  }

  @Test
  public void testInterruptedPipeDropCanRetryTaskCleanup() throws Exception {
    final String pipeName = "interrupted_drop_" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final AtomicBoolean taskDropped = new AtomicBoolean();
    final InterruptingDropPipeTaskAgent agent = new InterruptingDropPipeTaskAgent();
    final PipeMeta pipeMeta = generatePipeMeta(pipeName, creationTime);
    agent.createPipeForTest(pipeMeta);

    final Field managerField = PipeTaskAgent.class.getDeclaredField("pipeTaskManager");
    managerField.setAccessible(true);
    final PipeTaskManager manager = (PipeTaskManager) managerField.get(agent);
    manager.addPipeTask(
        pipeMeta.getStaticMeta(),
        TEST_REGION_ID,
        new PipeTask() {
          @Override
          public void create() {}

          @Override
          public void drop() {
            taskDropped.set(true);
          }

          @Override
          public void start() {}

          @Override
          public void stop() {}
        });

    try {
      agent.interruptNextRun();
      try {
        agent.dropPipeForTest(pipeName, creationTime);
        Assert.fail("Expected the interrupted pipe drop to fail");
      } catch (final PipeException expected) {
        // The DROPPED metadata and task mapping must remain available for retry.
      }
      Assert.assertTrue(Thread.interrupted());
      Assert.assertNotNull(agent.getPipeMetaForTest(pipeName, creationTime));
      Assert.assertNotNull(manager.getPipeTasks(pipeMeta.getStaticMeta()));

      Assert.assertTrue(agent.dropPipeForTest(pipeName, creationTime));
      Assert.assertTrue(taskDropped.get());
      Assert.assertNull(agent.getPipeMetaForTest(pipeName, creationTime));
    } finally {
      Thread.interrupted();
      if (agent.getPipeMetaForTest(pipeName, creationTime) != null) {
        agent.dropPipeForTest(pipeName, creationTime);
      }
    }
  }

  private static void assertFailedPipeDropClearsOnlyItsRateLimiter(final boolean dropByName)
      throws Exception {
    final String pipeName = "failed_drop_rate_limiter_" + System.nanoTime();
    final String activePipeName = "active_drop_rate_limiter_" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final Pair<String, Long> activePipeKey = new Pair<>(activePipeName, creationTime);
    final DummyPipeTaskAgent agent = new FailingDropPipeTaskAgent();
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> rateLimiters = getRateLimiterMap();

    try {
      rateLimiters.put(pipeKey, new PipeEndPointRateLimiter(pipeName, creationTime, 1.0));
      final PipeEndPointRateLimiter activePipeLimiter =
          new PipeEndPointRateLimiter(activePipeName, creationTime, 1.0);
      rateLimiters.put(activePipeKey, activePipeLimiter);
      agent.createPipeForTest(generatePipeMeta(pipeName, creationTime));

      try {
        if (dropByName) {
          agent.dropPipeByNameForTest(pipeName);
        } else {
          agent.dropPipeForTest(pipeName, creationTime);
        }
        Assert.fail("Expected the pipe task drop to fail");
      } catch (final IllegalStateException expected) {
        Assert.assertFalse(rateLimiters.containsKey(pipeKey));
        Assert.assertSame(activePipeLimiter, rateLimiters.get(activePipeKey));
      }

      final PipeEndPointRateLimiter latePipeLimiter =
          new PipeEndPointRateLimiter(pipeName, creationTime, 1.0);
      rateLimiters.put(pipeKey, latePipeLimiter);
      if (dropByName) {
        Assert.assertFalse(agent.dropPipeByNameForTest(pipeName));
      } else {
        Assert.assertFalse(agent.dropPipeForTest(pipeName, creationTime));
      }
      Assert.assertFalse(rateLimiters.containsKey(pipeKey));
      Assert.assertSame(activePipeLimiter, rateLimiters.get(activePipeKey));
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      IoTDBSink.clearPipeRateLimiter(activePipeName, creationTime);
    }
  }

  private static void assertPipeDropClearsSharedRuntimeState(final boolean dropByName)
      throws Exception {
    final String pipeName = "runtime_state_cleanup_" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final int regionId = 17;
    final DummyPipeTaskAgent agent = new DummyPipeTaskAgent();
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> rateLimiters = getRateLimiterMap();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);

    try {
      commitManager.register(pipeName, creationTime, regionId, "test-sink");
      final CommitterKey committerKey =
          commitManager.getCommitterKey(pipeName, creationTime, regionId);
      final CommitterKey restartTimesKey = new CommitterKey(pipeName, creationTime, regionId, -1);
      rateLimiters.put(pipeKey, new PipeEndPointRateLimiter(pipeName, creationTime, 1.0));
      agent.createPipeForTest(generatePipeMeta(pipeName, creationTime));

      if (dropByName) {
        Assert.assertTrue(agent.dropPipeByNameForTest(pipeName));
      } else {
        Assert.assertTrue(agent.dropPipeForTest(pipeName, creationTime));
      }

      Assert.assertFalse(
          getCommitManagerMap(commitManager, "eventCommitterMap").containsKey(committerKey));
      Assert.assertFalse(
          getCommitManagerMap(commitManager, "eventCommitterRestartTimesMap")
              .containsKey(restartTimesKey));
      Assert.assertFalse(rateLimiters.containsKey(pipeKey));
    } finally {
      commitManager.clear(pipeName, creationTime);
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      final PipeMeta pipeMeta = agent.getPipeMetaForTest(pipeName, creationTime);
      if (pipeMeta != null) {
        agent.dropPipeForTest(pipeName, creationTime);
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<Pair<String, Long>, PipeEndPointRateLimiter> getRateLimiterMap()
      throws ReflectiveOperationException {
    final Field field = IoTDBSink.class.getDeclaredField("PIPE_END_POINT_RATE_LIMITER_MAP");
    field.setAccessible(true);
    return (Map<Pair<String, Long>, PipeEndPointRateLimiter>) field.get(null);
  }

  private static Map<?, ?> getCommitManagerMap(
      final PipeEventCommitManager commitManager, final String fieldName)
      throws ReflectiveOperationException {
    final Field field = PipeEventCommitManager.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    return (Map<?, ?>) field.get(commitManager);
  }

  @SuppressWarnings("unchecked")
  private static Map<?, ?> getMapField(final PipeTaskAgent agent, final String fieldName)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field = PipeTaskAgent.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    return (Map<?, ?>) field.get(agent);
  }

  private static PipeMeta generatePipeMeta(final String pipeName, final long creationTime) {
    return new PipeMeta(
        new PipeStaticMeta(
            pipeName, creationTime, new HashMap<>(), new HashMap<>(), new HashMap<>()),
        new PipeRuntimeMeta(new ConcurrentHashMap<>()));
  }

  private static void runAndRecordFailure(
      final Runnable operation, final AtomicReference<Throwable> failure) {
    try {
      operation.run();
    } catch (final Throwable e) {
      failure.compareAndSet(null, e);
    }
  }

  private static boolean waitForDrop(
      final DummyPipeTaskAgent agent, final String pipeName, final long creationTime)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (agent.getPipeMetaForTest(pipeName, creationTime) == null) {
        return true;
      }
      Thread.sleep(1);
    }
    return false;
  }

  private static class DummyPipeTaskAgent extends PipeTaskAgent {

    protected TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChangesForTest(
        final PipeMeta pipeMeta) {
      return handleSinglePipeMetaChanges(pipeMeta);
    }

    protected boolean canAcquireReadLockForTest() {
      if (!tryReadLockWithTimeOutInMs(100)) {
        return false;
      }
      releaseReadLock();
      return true;
    }

    protected boolean createPipeForTest(final PipeMeta pipeMeta) throws IllegalPathException {
      return createPipe(pipeMeta);
    }

    private void startPipeForTest(final String pipeName, final long creationTime) {
      startPipe(pipeName, creationTime);
    }

    protected boolean dropPipeForTest(final String pipeName, final long creationTime) {
      return dropPipe(pipeName, creationTime);
    }

    private boolean dropPipeByNameForTest(final String pipeName) {
      return dropPipe(pipeName);
    }

    protected PipeMeta getPipeMetaForTest(final String pipeName, final long creationTime) {
      return pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    }

    @Override
    protected boolean isShutdown() {
      return false;
    }

    @Override
    protected void thawRate(final String pipeName, final long creationTime) {
      // Do nothing
    }

    @Override
    protected void freezeRate(final String pipeName, final long creationTime) {
      // Do nothing
    }

    @Override
    protected Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromCoordinator) {
      return new HashMap<>();
    }

    @Override
    protected void createPipeTask(
        final int consensusGroupId,
        final PipeStaticMeta pipeStaticMeta,
        final org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta pipeTaskMeta) {
      // Do nothing
    }

    @Override
    protected void collectPipeMetaListInternal(
        final TPipeHeartbeatReq req, final TPipeHeartbeatResp resp) throws TException {
      // Do nothing
    }

    @Override
    public void runPipeTasks(
        final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle) {
      pipeTasks.forEach(runSingle);
    }
  }

  private static class WaitingPipeTaskAgent extends DummyPipeTaskAgent {

    private final PipeTask pipeTask;

    private WaitingPipeTaskAgent(final PipeTask pipeTask) {
      this.pipeTask = pipeTask;
    }

    @Override
    protected Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromCoordinator) {
      return Map.of(TEST_REGION_ID, pipeTask);
    }
  }

  private static class InterruptingDropPipeTaskAgent extends DummyPipeTaskAgent {

    private boolean interruptNextRun;

    private void interruptNextRun() {
      interruptNextRun = true;
    }

    @Override
    public void runPipeTasks(
        final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle) {
      if (interruptNextRun) {
        interruptNextRun = false;
        Thread.currentThread().interrupt();
        throw new PipeException("Interrupted while dropping pipe tasks");
      }
      super.runPipeTasks(pipeTasks, runSingle);
    }
  }

  private static class OrderedPipeTaskAgent extends DummyPipeTaskAgent {

    private final PipeTask firstTask;

    private OrderedPipeTaskAgent(final PipeTask firstTask) {
      this.firstTask = firstTask;
    }

    @Override
    public void runPipeTasks(
        final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle) {
      if (pipeTasks.contains(firstTask)) {
        runSingle.accept(firstTask);
        pipeTasks.stream().filter(pipeTask -> pipeTask != firstTask).forEach(runSingle);
      } else {
        pipeTasks.forEach(runSingle);
      }
    }
  }

  private static class AsyncWaitingPipeTaskAgent extends WaitingPipeTaskAgent {

    private final AtomicBoolean startupWaitFailed;
    private final AtomicReference<Thread> rollbackLockAcquisitionThread;
    private final ExecutorService pipeTaskExecutor = Executors.newSingleThreadExecutor();

    private AsyncWaitingPipeTaskAgent(
        final PipeTask pipeTask,
        final AtomicBoolean startupWaitFailed,
        final AtomicReference<Thread> rollbackLockAcquisitionThread) {
      super(pipeTask);
      this.startupWaitFailed = startupWaitFailed;
      this.rollbackLockAcquisitionThread = rollbackLockAcquisitionThread;
    }

    @Override
    protected void acquireWriteLock() {
      if (startupWaitFailed.get()) {
        rollbackLockAcquisitionThread.compareAndSet(null, Thread.currentThread());
      }
      super.acquireWriteLock();
    }

    @Override
    public void runPipeTasks(
        final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle) {
      final List<Future<?>> futures = new ArrayList<>();
      pipeTasks.forEach(
          pipeTask -> futures.add(pipeTaskExecutor.submit(() -> runSingle.accept(pipeTask))));
      try {
        for (final Future<?> future : futures) {
          future.get(5, TimeUnit.SECONDS);
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } catch (final java.util.concurrent.ExecutionException e) {
        throw new RuntimeException(e.getCause());
      } catch (final java.util.concurrent.TimeoutException e) {
        throw new RuntimeException(e);
      }
    }

    private void shutdown() {
      pipeTaskExecutor.shutdownNow();
    }
  }

  private static class FailingDropPipeTaskAgent extends DummyPipeTaskAgent {

    @Override
    protected Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromCoordinator) {
      return Map.of(
          17,
          new PipeTask() {
            @Override
            public void create() {}

            @Override
            public void drop() {
              throw new IllegalStateException("Expected test failure");
            }

            @Override
            public void start() {}

            @Override
            public void stop() {}
          });
    }
  }

  private static class BlockingFloatingMemoryMap extends ConcurrentHashMap<String, AtomicLong> {

    private static final long serialVersionUID = 1L;

    private final String pipeID;
    private final AtomicBoolean shouldPause = new AtomicBoolean();
    private final CountDownLatch updatePaused = new CountDownLatch(1);
    private final CountDownLatch resumeUpdate = new CountDownLatch(1);

    private BlockingFloatingMemoryMap(
        final Map<String, AtomicLong> originalMap, final String pipeID) {
      putAll(originalMap);
      this.pipeID = pipeID;
    }

    private void pauseNextUpdate() {
      shouldPause.set(true);
    }

    @Override
    public AtomicLong compute(
        final String key,
        final BiFunction<? super String, ? super AtomicLong, ? extends AtomicLong>
            remappingFunction) {
      return super.compute(
          key,
          (currentKey, currentValue) -> {
            final AtomicLong updatedValue = remappingFunction.apply(currentKey, currentValue);
            pauseIfNecessary(currentKey);
            return updatedValue;
          });
    }

    @Override
    public AtomicLong computeIfAbsent(
        final String key, final Function<? super String, ? extends AtomicLong> mappingFunction) {
      final AtomicLong value = super.computeIfAbsent(key, mappingFunction);
      pauseIfNecessary(key);
      return value;
    }

    private void pauseIfNecessary(final String key) {
      if (!pipeID.equals(key) || !shouldPause.compareAndSet(true, false)) {
        return;
      }
      updatePaused.countDown();
      try {
        if (!resumeUpdate.await(10, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Timed out waiting to resume floating memory update");
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }
}
