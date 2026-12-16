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

package org.apache.iotdb.commons.pipe.agent.task.subtask;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.task.execution.PipeSubtaskScheduler;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListeningScheduledExecutorService;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.helpers.MessageFormatter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PipeSubtaskTest {

  @Test
  public void testFirstExecutionTimeoutTracksDataNodeConnectionTimeout() {
    final int previousTimeout =
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    try {
      CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(12_000);
      Assert.assertEquals(2_000L, PipeSubtask.getFirstExecutionTimeoutInMs());
    } finally {
      CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(previousTimeout);
    }
  }

  @Test
  public void testFirstExecutionDeadlineCanExpireWithoutFailingStartup() throws Exception {
    final TestSubtask subtask = new TestSubtask();
    subtask.prepareForStart();

    Assert.assertFalse(subtask.awaitFirstExecutionUntil(System.nanoTime() - 1));
  }

  @Test
  public void testFirstExecutionDeadlineMessageSubstitutesDisplayTaskId() {
    final String displayTaskId = "display-task-id";
    final String message =
        MessageFormatter.arrayFormat(
                PipeMessages
                    .LOG_FIRST_EXECUTION_OF_SUBTASK_ARG_DID_NOT_START_BEFORE_THE_PIPE_TASK_STARTUP_DEADLINE_AE1C5F39,
                new Object[] {displayTaskId})
            .getMessage();

    Assert.assertTrue(message.contains(displayTaskId));
    Assert.assertFalse(message.contains("%s"));
  }

  @Test
  public void testFirstExecutionSignalIsResetForEachStart() throws Exception {
    final TestSubtask subtask = new TestSubtask();
    final ExecutorService workerExecutor = Executors.newSingleThreadExecutor();
    try {
      for (int startCount = 0; startCount < 2; startCount++) {
        subtask.prepareForStart();
        subtask.allowSubmittingSelf();
        Assert.assertFalse(subtask.awaitFirstExecution(1, TimeUnit.MILLISECONDS));
        subtask.scheduleOneExecution();

        final Future<Boolean> execution = workerExecutor.submit(subtask);
        subtask.awaitFirstExecution(1, TimeUnit.SECONDS);
        Assert.assertFalse(execution.get(1, TimeUnit.SECONDS));
        subtask.disallowSubmittingSelf();
      }
    } finally {
      workerExecutor.shutdownNow();
    }
  }

  @Test
  public void testStoppedQueuedExecutionDoesNotSatisfyNextStart() throws Exception {
    final TestSubtask subtask = new TestSubtask();
    final ExecutorService workerExecutor = Executors.newSingleThreadExecutor();
    final CountDownLatch queuedWorkerReady = new CountDownLatch(1);
    final CountDownLatch allowQueuedWorkerToRun = new CountDownLatch(1);
    try {
      subtask.prepareForStart();
      subtask.allowSubmittingSelf();
      subtask.scheduleOneExecution();
      final Future<Boolean> queuedExecution =
          workerExecutor.submit(
              () -> {
                queuedWorkerReady.countDown();
                allowQueuedWorkerToRun.await();
                return subtask.call();
              });
      Assert.assertTrue(queuedWorkerReady.await(1, TimeUnit.SECONDS));

      subtask.disallowSubmittingSelf();
      subtask.prepareForStart();
      allowQueuedWorkerToRun.countDown();

      Assert.assertFalse(queuedExecution.get(1, TimeUnit.SECONDS));
      Assert.assertFalse(subtask.awaitFirstExecution(1, TimeUnit.MILLISECONDS));

      subtask.allowSubmittingSelf();
      subtask.scheduleOneExecution();
      final Future<Boolean> currentExecution = workerExecutor.submit(subtask);
      subtask.awaitFirstExecution(1, TimeUnit.SECONDS);
      Assert.assertFalse(currentExecution.get(1, TimeUnit.SECONDS));
    } finally {
      allowQueuedWorkerToRun.countDown();
      workerExecutor.shutdownNow();
    }
  }

  private static class TestSubtask extends PipeSubtask {

    private final PipeSubtaskScheduler scheduler;

    private TestSubtask() {
      super("test", 0);
      scheduler = mock(PipeSubtaskScheduler.class);
      subtaskScheduler = scheduler;
    }

    private void scheduleOneExecution() {
      when(scheduler.schedule()).thenReturn(true, false);
    }

    @Override
    public void bindExecutors(
        final ListeningExecutorService workerExecutor,
        final ListeningScheduledExecutorService scheduledExecutor,
        final ExecutorService callbackExecutor,
        final PipeSubtaskScheduler scheduler) {
      subtaskScheduler = scheduler;
    }

    @Override
    protected boolean executeOnce() {
      return false;
    }

    @Override
    public void submitSelf() {}

    @Override
    public void onFailure(final Throwable throwable) {}
  }
}
