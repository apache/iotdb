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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.pipe.agent.task;

import org.apache.iotdb.commons.pipe.agent.task.stage.PipeTaskStage;

import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class PipeDataNodeTaskTest {

  private static final long TEST_TIMEOUT_SECONDS = 10L;

  @Test
  public void testStartStartsSinkAndProcessorBeforeSource() {
    final List<String> startedStages = new ArrayList<>();
    final PipeDataNodeTask task =
        new PipeDataNodeTask(
            "pipe",
            1,
            1,
            new RecordingStage("source", startedStages),
            new RecordingStage("processor", startedStages),
            new RecordingStage("sink", startedStages));

    task.create();
    task.start();

    Assert.assertEquals(Arrays.asList("sink", "processor", "source"), startedStages);
  }

  @Test
  public void testAwaitSharesTheFirstExecutionDeadlineAcrossDownstreamStages() {
    final List<Long> deadlines = new ArrayList<>();
    final PipeDataNodeTask task =
        new PipeDataNodeTask(
            "pipe",
            1,
            1,
            new DeadlineRecordingStage("source", new ArrayList<>(), deadlines),
            new DeadlineRecordingStage("processor", new ArrayList<>(), deadlines),
            new DeadlineRecordingStage("sink", new ArrayList<>(), deadlines));

    task.create();
    task.start();
    Assert.assertTrue(deadlines.isEmpty());
    task.awaitFirstExecutionUntil(123L);

    Assert.assertEquals(Arrays.asList(123L, 123L), deadlines);
  }

  @Test
  public void testStartFailureStopsPreviouslyStartedStagesInReverseOrder() {
    final List<String> stageEvents = new ArrayList<>();
    final PipeDataNodeTask task =
        new PipeDataNodeTask(
            "pipe",
            1,
            1,
            new RecordingStage("source", stageEvents, new IllegalStateException("failed")),
            new RecordingStage("processor", stageEvents),
            new RecordingStage("sink", stageEvents));

    task.create();

    Assert.assertThrows(IllegalStateException.class, task::start);
    Assert.assertEquals(
        Arrays.asList("sink", "processor", "source", "stop-processor", "stop-sink"), stageEvents);
  }

  @Test
  public void testStopDoesNotInterleaveWithAnInProgressStart() throws Exception {
    final List<String> stageEvents = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch sinkStartEntered = new CountDownLatch(1);
    final CountDownLatch allowSinkStartToComplete = new CountDownLatch(1);
    final PipeDataNodeTask task =
        new PipeDataNodeTask(
            "pipe",
            1,
            1,
            new RecordingStage("source", stageEvents),
            new RecordingStage("processor", stageEvents),
            new BlockingStage("sink", stageEvents, sinkStartEntered, allowSinkStartToComplete));
    task.create();

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> start = executor.submit(task::start);
      Assert.assertTrue(sinkStartEntered.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));

      final CountDownLatch stopAttempted = new CountDownLatch(1);
      final Future<?> stop =
          executor.submit(
              () -> {
                stopAttempted.countDown();
                task.stop();
              });
      Assert.assertTrue(stopAttempted.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Assert.assertThrows(TimeoutException.class, () -> stop.get(100, TimeUnit.MILLISECONDS));

      allowSinkStartToComplete.countDown();
      start.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      stop.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    } finally {
      allowSinkStartToComplete.countDown();
      executor.shutdownNow();
    }

    Assert.assertEquals(
        Arrays.asList("sink", "processor", "source", "stop-source", "stop-processor", "stop-sink"),
        stageEvents);
  }

  private static class RecordingStage extends PipeTaskStage {

    private final String stageName;
    private final List<String> startedStages;
    private final RuntimeException startException;

    private RecordingStage(final String stageName, final List<String> startedStages) {
      this(stageName, startedStages, null);
    }

    private RecordingStage(
        final String stageName,
        final List<String> startedStages,
        final RuntimeException startException) {
      this.stageName = stageName;
      this.startedStages = startedStages;
      this.startException = startException;
    }

    @Override
    protected void createSubtask() {}

    @Override
    protected void startSubtask() {
      startedStages.add(stageName);
      if (startException != null) {
        throw startException;
      }
    }

    @Override
    protected void stopSubtask() {
      startedStages.add("stop-" + stageName);
    }

    @Override
    protected void dropSubtask() {}
  }

  private static class BlockingStage extends RecordingStage {

    private final CountDownLatch startEntered;
    private final CountDownLatch allowStartToComplete;

    private BlockingStage(
        final String stageName,
        final List<String> startedStages,
        final CountDownLatch startEntered,
        final CountDownLatch allowStartToComplete) {
      super(stageName, startedStages);
      this.startEntered = startEntered;
      this.allowStartToComplete = allowStartToComplete;
    }

    @Override
    protected void startSubtask() {
      super.startSubtask();
      startEntered.countDown();
      try {
        allowStartToComplete.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }

  private static class DeadlineRecordingStage extends RecordingStage {

    private final List<Long> deadlines;

    private DeadlineRecordingStage(
        final String stageName, final List<String> stageEvents, final List<Long> deadlines) {
      super(stageName, stageEvents);
      this.deadlines = deadlines;
    }

    @Override
    public void awaitFirstExecutionUntil(final long firstExecutionDeadlineNanos) {
      deadlines.add(firstExecutionDeadlineNanos);
    }
  }
}
