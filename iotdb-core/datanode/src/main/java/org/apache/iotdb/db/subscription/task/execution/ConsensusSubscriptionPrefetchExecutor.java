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

package org.apache.iotdb.db.subscription.task.execution;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.IoTThreadFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.subscription.task.subtask.ConsensusPrefetchSubtask;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ConsensusSubscriptionPrefetchExecutor {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(ConsensusSubscriptionPrefetchExecutor.class);

  private static final AtomicInteger ID_GENERATOR = new AtomicInteger(0);

  private static final int PROGRESS_QUERY_THREAD_COUNT = 2;

  private static final int MAX_PENDING_PROGRESS_QUERIES = 64;

  private final String workerThreadName;
  private final String schedulerThreadName;
  private final int workerThreadNum;

  private final BlockingQueue<ConsensusPrefetchSubtask> readyQueue = new LinkedBlockingQueue<>();
  private final Map<String, ConsensusPrefetchSubtask> taskIdToSubtask = new ConcurrentHashMap<>();
  private final AtomicBoolean shutdown = new AtomicBoolean(false);

  private final ExecutorService workerPool;
  private final ExecutorService progressQueryPool;
  private final ScheduledExecutorService delayedScheduler;

  public ConsensusSubscriptionPrefetchExecutor() {
    final int executorId = ID_GENERATOR.getAndIncrement();
    this.workerThreadNum =
        Math.max(
            1,
            SubscriptionConfig.getInstance()
                .getSubscriptionConsensusPrefetchExecutorMaxThreadNum());
    this.workerThreadName =
        ThreadName.SUBSCRIPTION_CONSENSUS_PREFETCH_EXECUTOR_POOL.getName() + "-" + executorId;
    this.schedulerThreadName =
        ThreadName.SUBSCRIPTION_CONSENSUS_PREFETCH_SCHEDULER.getName() + "-" + executorId;
    this.workerPool = IoTDBThreadPoolFactory.newFixedThreadPool(workerThreadNum, workerThreadName);
    final String progressQueryThreadName =
        ThreadName.SUBSCRIPTION_CONSENSUS_PROGRESS_QUERY_POOL.getName() + "-" + executorId;
    this.progressQueryPool =
        IoTDBThreadPoolFactory.newThreadPool(
            PROGRESS_QUERY_THREAD_COUNT,
            PROGRESS_QUERY_THREAD_COUNT,
            0L,
            TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(MAX_PENDING_PROGRESS_QUERIES),
            new IoTThreadFactory(progressQueryThreadName),
            progressQueryThreadName);
    this.delayedScheduler =
        IoTDBThreadPoolFactory.newSingleThreadScheduledExecutor(schedulerThreadName);

    for (int i = 0; i < workerThreadNum; i++) {
      workerPool.submit(this::workerLoop);
    }
  }

  public synchronized boolean register(final ConsensusPrefetchSubtask subtask) {
    if (shutdown.get()) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUS_PREFETCH_EXECUTOR_IS_SHUTDOWN_SKIP_REGISTERING_83E36171,
          subtask.getTaskId());
      return false;
    }
    if (taskIdToSubtask.putIfAbsent(subtask.getTaskId(), subtask) != null) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_LOG_CONSENSUS_PREFETCH_SUBTASK_IS_ALREADY_REGISTERED_419FE7AD,
          subtask.getTaskId());
      return false;
    }
    subtask.bindExecutor(this);
    return true;
  }

  public synchronized void deregister(final String taskId) {
    final ConsensusPrefetchSubtask subtask = taskIdToSubtask.remove(taskId);
    if (subtask == null) {
      return;
    }
    readyQueue.remove(subtask);
    subtask.cancelPendingExecution();
    subtask.close();
  }

  /** Removes a detached queue's task only if it still owns the registration. */
  public synchronized void deregister(final ConsensusPrefetchSubtask subtask) {
    if (!taskIdToSubtask.remove(subtask.getTaskId(), subtask)) {
      return;
    }
    readyQueue.remove(subtask);
    subtask.cancelPendingExecution();
    subtask.close();
  }

  public void enqueue(final ConsensusPrefetchSubtask subtask) {
    if (shutdown.get() || subtask.isClosed()) {
      return;
    }
    readyQueue.offer(subtask);
  }

  public boolean submitProgressQuery(final Runnable query) {
    if (shutdown.get()) {
      return false;
    }
    try {
      progressQueryPool.execute(query);
      return true;
    } catch (final RejectedExecutionException e) {
      return false;
    }
  }

  public void schedule(
      final ConsensusPrefetchSubtask subtask, final long delayMs, final long delayedToken) {
    if (shutdown.get() || subtask.isClosed()) {
      return;
    }
    delayedScheduler.schedule(
        () -> {
          if (!shutdown.get()) {
            subtask.fireScheduledWakeup(delayedToken);
          }
        },
        delayMs,
        TimeUnit.MILLISECONDS);
  }

  public synchronized void shutdown() {
    if (!shutdown.compareAndSet(false, true)) {
      return;
    }

    for (final ConsensusPrefetchSubtask subtask : taskIdToSubtask.values()) {
      readyQueue.remove(subtask);
      subtask.cancelPendingExecution();
      subtask.close();
    }
    taskIdToSubtask.clear();
    readyQueue.clear();

    delayedScheduler.shutdownNow();
    progressQueryPool.shutdownNow();
    workerPool.shutdownNow();
  }

  public boolean isShutdown() {
    return shutdown.get();
  }

  private void workerLoop() {
    try {
      while (!shutdown.get() && !Thread.currentThread().isInterrupted()) {
        final ConsensusPrefetchSubtask subtask = readyQueue.take();
        if (subtask.isClosed()) {
          continue;
        }
        subtask.runOneRound();
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final Throwable t) {
      LOGGER.error(
          DataNodePipeMessages.PIPE_LOG_CONSENSUS_PREFETCH_WORKER_LOOP_EXITS_ABNORMALLY_531EE564,
          t);
    }
  }
}
