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

package org.apache.iotdb.commons.pipe.agent.task.subtask;

import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.pipe.agent.task.execution.PipeSubtaskExecutor;
import org.apache.iotdb.commons.pipe.agent.task.execution.PipeSubtaskScheduler;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.ExecutorService;

public class PipeSubtaskLogSanitizationTest {

  private static final String PASSWORD = "plain-text-password";
  private static final String TOKEN = "plain-text-token";
  private static final String RAW_TASK_ID =
      "pipe_{sink.password=" + PASSWORD + ",sink.token=" + TOKEN + "}_1_0";
  private static final String DISPLAY_TASK_ID = "pipe-display-" + System.nanoTime();

  @Test
  public void testFailureAndRecoveryLogsUseDisplayTaskID() {
    final Logger reportableLogger = (Logger) LoggerFactory.getLogger(PipeReportableSubtask.class);
    final Logger subtaskLogger = (Logger) LoggerFactory.getLogger(PipeSubtask.class);
    final ListAppender<ILoggingEvent> reportableAppender = new ListAppender<>();
    final ListAppender<ILoggingEvent> subtaskAppender = new ListAppender<>();
    reportableAppender.start();
    subtaskAppender.start();
    reportableLogger.addAppender(reportableAppender);
    subtaskLogger.addAppender(subtaskAppender);

    try {
      final TestReportableSubtask subtask = new TestReportableSubtask();
      subtask.onFailure(new RuntimeException("first failure"));

      subtask.setLastEvent(Mockito.mock(EnrichedEvent.class));
      subtask.retryCount.set(0);
      subtask.onFailure(new RuntimeException("reportable failure"));

      subtask.retryCount.set(PipeSubtask.MAX_RETRY_TIMES);
      subtask.onFailure(new RuntimeException("exhausted failure"));

      subtask.retryCount.set(1);
      subtask.onSuccess(Boolean.TRUE);

      assertSanitized(reportableAppender.list);
      assertSanitized(subtaskAppender.list);
    } finally {
      reportableLogger.detachAppender(reportableAppender);
      reportableAppender.stop();
      subtaskLogger.detachAppender(subtaskAppender);
      subtaskAppender.stop();
    }
  }

  @Test
  public void testExecutorLifecycleLogsUseDisplayTaskID() {
    final Logger logger = (Logger) LoggerFactory.getLogger(PipeSubtaskExecutor.class);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);

    final TestExecutor executor = new TestExecutor();
    try {
      final TestSubtask successfulClose = new TestSubtask(RAW_TASK_ID, false);
      executor.register(successfulClose);
      executor.start(RAW_TASK_ID);
      executor.deregister(RAW_TASK_ID);
      executor.start(RAW_TASK_ID);
      executor.stop(RAW_TASK_ID);

      final TestSubtask failedClose = new TestSubtask(RAW_TASK_ID + "-failed", true);
      executor.register(failedClose);
      executor.start(failedClose.getTaskID());
      executor.deregister(failedClose.getTaskID());

      assertSanitized(appender.list);
    } finally {
      executor.shutdown();
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  private static void assertSanitized(final List<ILoggingEvent> events) {
    Assert.assertFalse(events.isEmpty());
    boolean containsDisplayTaskID = false;
    for (final ILoggingEvent event : events) {
      final String message = event.getFormattedMessage();
      Assert.assertFalse(message.contains(RAW_TASK_ID));
      Assert.assertFalse(message.contains(PASSWORD));
      Assert.assertFalse(message.contains(TOKEN));
      containsDisplayTaskID |= message.contains(DISPLAY_TASK_ID);
    }
    Assert.assertTrue(containsDisplayTaskID);
  }

  private static class TestReportableSubtask extends PipeReportableSubtask {

    TestReportableSubtask() {
      super(RAW_TASK_ID, 1);
    }

    @Override
    public void bindExecutors(
        final ListeningExecutorService workerExecutor,
        final ListeningScheduledExecutorService scheduledExecutor,
        final ExecutorService callbackExecutor,
        final PipeSubtaskScheduler scheduler) {}

    @Override
    protected String getRootCause(final Throwable throwable) {
      return throwable.getMessage();
    }

    @Override
    protected void report(final EnrichedEvent event, final PipeRuntimeException exception) {}

    @Override
    protected boolean executeOnce() {
      return false;
    }

    @Override
    public void submitSelf() {}

    @Override
    protected long getSleepIntervalBasedOnThrowable(final Throwable throwable) {
      return 0;
    }

    @Override
    public String getDisplayTaskID() {
      return DISPLAY_TASK_ID;
    }
  }

  private static class TestExecutor extends PipeSubtaskExecutor {

    TestExecutor() {
      super(1, "PipeSubtaskLogSanitizationTest", false);
    }
  }

  private static class TestSubtask extends PipeSubtask {

    private final boolean failClose;

    TestSubtask(final String taskID, final boolean failClose) {
      super(taskID, 1);
      this.failClose = failClose;
    }

    @Override
    public void bindExecutors(
        final ListeningExecutorService workerExecutor,
        final ListeningScheduledExecutorService scheduledExecutor,
        final ExecutorService callbackExecutor,
        final PipeSubtaskScheduler scheduler) {}

    @Override
    protected boolean executeOnce() {
      return false;
    }

    @Override
    public void onFailure(final Throwable throwable) {}

    @Override
    public void submitSelf() {}

    @Override
    public void close() {
      if (failClose) {
        throw new RuntimeException("close failed");
      }
      super.close();
    }

    @Override
    public String getDisplayTaskID() {
      return DISPLAY_TASK_ID;
    }
  }
}
