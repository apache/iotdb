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

package org.apache.iotdb.db.storageengine.dataregion.compaction.schedule;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.WrappedThreadPoolExecutor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.service.IService;
import org.apache.iotdb.commons.service.ServiceType;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskStatus;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.AbstractCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.comparator.DefaultCompactionTaskComparatorImpl;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.IntSupplier;

/** CompactionMergeTaskPoolManager provides a ThreadPool tPro queue and run all compaction tasks. */
@SuppressWarnings("squid:S6548")
public class CompactionTaskManager implements IService {
  private static final Logger logger =
      LoggerFactory.getLogger(IoTDBConstant.COMPACTION_LOGGER_NAME);

  private static final long MAX_WAITING_TIME = 120_000L;

  private static final CompactionTaskManager INSTANCE = new CompactionTaskManager();

  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  // The shared thread pool that executes all compaction workers.
  private WrappedThreadPoolExecutor taskExecutionPool;
  private volatile boolean stopAllCompactionWorker = false;

  // The thread pool that executes the sub compaction task.
  private WrappedThreadPoolExecutor subCompactionTaskExecutionPool;

  // Candidate queues and logical workers grouped by the storage resource they consume.
  private final Map<CompactionResourceType, CompactionResource> compactionResources =
      createCompactionResources();
  // <StorageGroup-DataRegionId,futureSet>, it is used to store all compaction tasks under each
  // virtualStorageGroup
  private final Map<String, Map<AbstractCompactionTask, Future<CompactionTaskSummary>>>
      databaseTasks = new ConcurrentHashMap<>();
  private final AtomicInteger finishedTaskNum = new AtomicInteger(0);

  private final RateLimiter mergeWriteRateLimiter =
      RateLimiter.create(
          config.getCompactionWriteThroughputMbPerSec() <= 0
              ? Double.MAX_VALUE
              : config.getCompactionWriteThroughputMbPerSec() * 1024.0 * 1024.0);
  private final RateLimiter compactionReadOperationRateLimiter =
      RateLimiter.create(
          config.getCompactionReadOperationPerSec() <= 0
              ? Double.MAX_VALUE
              : config.getCompactionReadOperationPerSec());
  private final RateLimiter compactionReadThroughputRateLimiter =
      RateLimiter.create(
          config.getCompactionReadThroughputMbPerSec() <= 0
              ? Double.MAX_VALUE
              : config.getCompactionReadThroughputMbPerSec() * 1024.0 * 1024.0);

  private volatile boolean init = false;
  private AtomicLong compactionConfigVersion = new AtomicLong(0);

  private enum CompactionResourceType {
    NORMAL
  }

  private record CompactionResource(
      CompactionTaskQueue candidateQueue,
      IntSupplier workerCountSupplier,
      BiFunction<Integer, CompactionTaskQueue, CompactionWorker> workerFactory) {}

  private Map<CompactionResourceType, CompactionResource> createCompactionResources() {
    Map<CompactionResourceType, CompactionResource> resources =
        new EnumMap<>(CompactionResourceType.class);
    int queueSize = config.getCandidateCompactionTaskQueueSize();
    resources.put(
        CompactionResourceType.NORMAL,
        new CompactionResource(
            new CompactionTaskQueue(queueSize, new DefaultCompactionTaskComparatorImpl()),
            () -> Math.max(1, config.getCompactionThreadCount()),
            CompactionWorker::new));
    return resources;
  }

  public static CompactionTaskManager getInstance() {
    return INSTANCE;
  }

  public boolean isStopAllCompactionWorker() {
    return stopAllCompactionWorker;
  }

  public long getCurrentCompactionConfigVersion() {
    return compactionConfigVersion.get();
  }

  public void incrCompactionConfigVersion() {
    this.compactionConfigVersion.incrementAndGet();
  }

  @Override
  public synchronized void start() {
    if (!init) {
      initThreadPool();
      for (CompactionResource resource : compactionResources.values()) {
        CompactionTaskQueue queue = resource.candidateQueue();
        queue.regsitPollLastHook(
            AbstractCompactionTask::resetCompactionCandidateStatusForAllSourceFiles);
        queue.regsitPollLastHook(AbstractCompactionTask::handleTaskCleanup);
      }
      init = true;
    }
    logger.info(StorageEngineMessages.COMPACTION_TASK_MANAGER_STARTED);
  }

  public boolean isInit() {
    return this.init;
  }

  private void initThreadPool() {
    int totalWorkerNum = compactionResources.values().stream().mapToInt(this::getWorkerCount).sum();
    this.taskExecutionPool =
        (WrappedThreadPoolExecutor)
            IoTDBThreadPoolFactory.newFixedThreadPool(
                totalWorkerNum, ThreadName.COMPACTION_WORKER.getName());
    this.taskExecutionPool.disableErrorLog();
    this.subCompactionTaskExecutionPool =
        (WrappedThreadPoolExecutor)
            IoTDBThreadPoolFactory.newFixedThreadPool(
                totalWorkerNum
                    * IoTDBDescriptor.getInstance().getConfig().getSubCompactionTaskNum(),
                ThreadName.COMPACTION_SUB_TASK.getName());
    this.subCompactionTaskExecutionPool.disableErrorLog();
    int workerId = 0;
    for (CompactionResource resource : compactionResources.values()) {
      int workerCount = getWorkerCount(resource);
      for (int i = 0; i < workerCount; ++i) {
        taskExecutionPool.submit(
            resource.workerFactory().apply(workerId++, resource.candidateQueue()));
      }
    }
  }

  private int getWorkerCount(CompactionResource resource) {
    return Math.max(0, resource.workerCountSupplier().getAsInt());
  }

  private void clearCandidateQueues() {
    compactionResources.values().forEach(resource -> resource.candidateQueue().clear());
  }

  @Override
  public void stop() {
    stopAllCompactionWorker = true;
    if (taskExecutionPool != null) {
      subCompactionTaskExecutionPool.shutdownNow();
      taskExecutionPool.shutdownNow();
      logger.info(StorageEngineMessages.WAITING_TASK_EXECUTION_POOL_SHUTDOWN);
      waitTermination();
      databaseTasks.clear();
      clearCandidateQueues();
    }
  }

  @Override
  public void waitAndStop(long milliseconds) {
    stopAllCompactionWorker = true;
    if (taskExecutionPool != null) {
      awaitTermination(subCompactionTaskExecutionPool, milliseconds);
      awaitTermination(taskExecutionPool, milliseconds);
      logger.info(StorageEngineMessages.WAITING_TASK_EXECUTION_POOL_SHUTDOWN_MS, milliseconds);
      waitTermination();
      databaseTasks.clear();
    }
  }

  @SuppressWarnings({"squid:S2142", "squid:S135", "VariableDeclarationUsageDistanceCheck"})
  public void waitAllCompactionFinish() {
    if (taskExecutionPool != null) {
      WrappedThreadPoolExecutor tmpThreadPool = taskExecutionPool;
      taskExecutionPool = null;
      clearCandidateQueues();
      while (true) {
        int totalSize = 0;
        for (Map<AbstractCompactionTask, Future<CompactionTaskSummary>> taskMap :
            databaseTasks.values()) {
          totalSize += taskMap.size();
        }
        if (totalSize > 0) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
            logger.error(StorageEngineMessages.INTERRUPTED_WAITING_ALL_TASK_FINISH, e);
            break;
          }
        } else {
          break;
        }
      }
      databaseTasks.clear();
      taskExecutionPool = tmpThreadPool;
      logger.info(StorageEngineMessages.ALL_COMPACTION_TASK_FINISH);
    }
  }

  private void waitTermination() {
    long startTime = System.currentTimeMillis();
    int timeMillis = 0;
    while (!subCompactionTaskExecutionPool.isTerminated() || !taskExecutionPool.isTerminated()) {
      try {
        Thread.sleep(200);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      timeMillis += 200;
      long time = System.currentTimeMillis() - startTime;
      if (timeMillis % 60_000 == 0) {
        logger.info(StorageEngineMessages.COMPACTION_MANAGER_WAIT_TO_STOP, time / 1000);
      }
    }
    taskExecutionPool = null;
    subCompactionTaskExecutionPool = null;
    init = false;
    databaseTasks.clear();
    logger.info(StorageEngineMessages.COMPACTION_MANAGER_STOPPED);
  }

  private void awaitTermination(ExecutorService service, long milliseconds) {
    try {
      service.shutdownNow();
      service.awaitTermination(milliseconds, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      logger.warn(StorageEngineMessages.COMPACTION_THREAD_POOL_CANNOT_CLOSE, milliseconds);
      Thread.currentThread().interrupt();
    }
    service.shutdownNow();
  }

  @Override
  public ServiceType getID() {
    return ServiceType.COMPACTION_SERVICE;
  }

  public boolean shouldSelectCrossSpaceCompactionTask() {
    // If the queue size accounts for less than 0.8 of the total capacity, select cross space
    // compaction task
    CompactionTaskQueue normalQueue =
        compactionResources.get(CompactionResourceType.NORMAL).candidateQueue();
    int waitingQueueRestSize = normalQueue.getMaxSize() - normalQueue.size();
    return 5 * waitingQueueRestSize >= normalQueue.size();
  }

  public boolean isWaitingQueueFull() {
    return compactionResources.values().stream()
        .map(CompactionResource::candidateQueue)
        .anyMatch(queue -> queue.size() == queue.getMaxSize());
  }

  /**
   * This method submit the compaction task to the PriorityQueue in CompactionTaskManager. Notice!
   * The task will not be submitted immediately. If the queue size is larger than max size, the task
   * with last priority will be removed from the task.
   *
   * @throws InterruptedException if there is an issue when put compaction task
   */
  public synchronized boolean addTaskToWaitingQueue(AbstractCompactionTask compactionTask)
      throws InterruptedException {
    if (!init
        || compactionResources.values().stream()
            .anyMatch(resource -> resource.candidateQueue().contains(compactionTask))
        || isTaskRunning(compactionTask)
        || compactionTask.getCompactionConfigVersion() < getCurrentCompactionConfigVersion()
        || !compactionTask.setSourceFilesToCompactionCandidate()) {
      return false;
    }

    CompactionResourceType resourceType = getResourceType(compactionTask);
    CompactionTaskQueue targetQueue = compactionResources.get(resourceType).candidateQueue();
    try {
      targetQueue.put(compactionTask);
    } catch (InterruptedException | RuntimeException e) {
      compactionTask.resetCompactionCandidateStatusForAllSourceFiles();
      throw e;
    }
    return true;
  }

  private CompactionResourceType getResourceType(AbstractCompactionTask task) {
    return CompactionResourceType.NORMAL;
  }

  private boolean isTaskRunning(AbstractCompactionTask task) {
    String regionWithDatabase =
        getDatabaseWithRegionId(task.getDatabaseName(), task.getDataRegionId());
    return databaseTasks
        .computeIfAbsent(regionWithDatabase, x -> new ConcurrentHashMap<>())
        .containsKey(task);
  }

  public RateLimiter getMergeWriteRateLimiter() {
    return mergeWriteRateLimiter;
  }

  public RateLimiter getCompactionReadRateLimiter() {
    return compactionReadThroughputRateLimiter;
  }

  public RateLimiter getCompactionReadOperationRateLimiter() {
    return compactionReadOperationRateLimiter;
  }

  public void setWriteMergeRate(final double throughputMbPerSec) {
    setRate(mergeWriteRateLimiter, throughputMbPerSec * 1024.0 * 1024.0);
  }

  public void setCompactionReadOperationRate(final double readOperationPerSec) {
    setRate(compactionReadOperationRateLimiter, readOperationPerSec);
  }

  public void setCompactionReadThroughputRate(final double throughputMbPerSec) {
    setRate(compactionReadThroughputRateLimiter, throughputMbPerSec * 1024.0 * 1024.0);
  }

  private void setRate(RateLimiter rateLimiter, double rate) {
    // if throughput = 0, disable rate limiting
    if (rate <= 0) {
      rate = Double.MAX_VALUE;
    }
    if (Math.abs(rateLimiter.getRate() - rate) > 0.0001) {
      rateLimiter.setRate(rate);
    }
  }

  public synchronized void removeRunningTaskFuture(AbstractCompactionTask task) {
    String regionWithDatabase =
        getDatabaseWithRegionId(task.getDatabaseName(), task.getDataRegionId());
    if (databaseTasks.containsKey(regionWithDatabase)) {
      databaseTasks.get(regionWithDatabase).remove(task);
    }
    finishedTaskNum.incrementAndGet();
  }

  public synchronized Future<Void> submitSubTask(Callable<Void> subCompactionTask)
      throws InterruptedException {
    if (subCompactionTaskExecutionPool != null && !subCompactionTaskExecutionPool.isShutdown()) {
      return subCompactionTaskExecutionPool.submit(subCompactionTask);
    }
    throw new InterruptedException();
  }

  /**
   * Abort all compactions of a database. The running compaction tasks will be returned as a list,
   * the compaction threads for the database are interrupted immediately. The outer caller can use
   * function isAnyTaskInListStillRunning to determine whether the tasks in list are finished.
   */
  public synchronized List<AbstractCompactionTask> abortCompaction(String databaseName) {
    List<AbstractCompactionTask> compactionTaskOfCurSG = new ArrayList<>();
    if (databaseTasks.containsKey(databaseName)) {
      for (Map.Entry<AbstractCompactionTask, Future<CompactionTaskSummary>> compactionTaskEntry :
          databaseTasks.get(databaseName).entrySet()) {
        compactionTaskEntry.getValue().cancel(true);
        compactionTaskOfCurSG.add(compactionTaskEntry.getKey());
      }
    }

    databaseTasks.remove(databaseName);

    clearCandidateQueues();
    return compactionTaskOfCurSG;
  }

  public boolean isAnyTaskInListStillRunning(List<AbstractCompactionTask> compactionTasks) {
    boolean anyTaskRunning = false;
    for (AbstractCompactionTask task : compactionTasks) {
      anyTaskRunning = anyTaskRunning || (task.isTaskRan() && !task.isTaskFinished());
    }
    return anyTaskRunning;
  }

  public int getExecutingTaskCount() {
    int runningTaskCnt = 0;
    for (Map<AbstractCompactionTask, Future<CompactionTaskSummary>> runningTaskMap :
        databaseTasks.values()) {
      runningTaskCnt += runningTaskMap.size();
    }
    return runningTaskCnt;
  }

  public int getTotalTaskCount() {
    return getExecutingTaskCount() + getCompactionCandidateTaskCount();
  }

  public int getCompactionCandidateTaskCount() {
    return compactionResources.values().stream()
        .mapToInt(resource -> resource.candidateQueue().size())
        .sum();
  }

  public synchronized List<AbstractCompactionTask> getRunningCompactionTaskList() {
    List<AbstractCompactionTask> tasks = new ArrayList<>();
    for (Map<AbstractCompactionTask, Future<CompactionTaskSummary>> runningTaskMap :
        databaseTasks.values()) {
      tasks.addAll(runningTaskMap.keySet());
    }
    return tasks;
  }

  public long getFinishedTaskNum() {
    return finishedTaskNum.get();
  }

  public void recordTask(AbstractCompactionTask task, Future<CompactionTaskSummary> summary) {
    databaseTasks
        .computeIfAbsent(
            getDatabaseWithRegionId(task.getDatabaseName(), task.getDataRegionId()),
            x -> new ConcurrentHashMap<>())
        .put(task, summary);
  }

  private void getWaitingTaskStatus(
      Map<CompactionTaskType, Map<CompactionTaskStatus, Integer>> statistic) {
    List<AbstractCompactionTask> waitingTaskList = new ArrayList<>();
    compactionResources
        .values()
        .forEach(
            resource -> waitingTaskList.addAll(resource.candidateQueue().getAllElementAsList()));
    for (AbstractCompactionTask task : waitingTaskList) {
      statistic
          .computeIfAbsent(
              task.getCompactionTaskType(), x -> new EnumMap<>(CompactionTaskStatus.class))
          .compute(CompactionTaskStatus.WAITING, (k, v) -> v == null ? 1 : v + 1);
    }
  }

  private void getRunningTaskStatus(
      Map<CompactionTaskType, Map<CompactionTaskStatus, Integer>> statistic) {
    List<AbstractCompactionTask> runningTaskList = this.getRunningCompactionTaskList();
    for (AbstractCompactionTask task : runningTaskList) {
      statistic
          .computeIfAbsent(
              task.getCompactionTaskType(), x -> new EnumMap<>(CompactionTaskStatus.class))
          .compute(CompactionTaskStatus.RUNNING, (k, v) -> v == null ? 1 : v + 1);
    }
  }

  public Map<CompactionTaskType, Map<CompactionTaskStatus, Integer>> getCompactionTaskStatistic() {
    Map<CompactionTaskType, Map<CompactionTaskStatus, Integer>> statistic =
        new EnumMap<>(CompactionTaskType.class);

    // update statistic of waiting tasks
    getWaitingTaskStatus(statistic);

    // update statistic of running tasks
    getRunningTaskStatus(statistic);

    return statistic;
  }

  public static String getDatabaseWithRegionId(String databaseName, String dataRegionId) {
    return databaseName + "-" + dataRegionId;
  }

  public void restart() throws InterruptedException {
    stopAllCompactionWorker = true;
    if (subCompactionTaskExecutionPool != null) {
      this.subCompactionTaskExecutionPool.shutdownNow();
      if (!this.subCompactionTaskExecutionPool.awaitTermination(
          MAX_WAITING_TIME, TimeUnit.MILLISECONDS)) {
        throw new InterruptedException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_HAS_BEEN_WAITING_OVER_S_SECONDS_FOR_ALL_SUB_COMPACTION_TASKS_76BD45D6,
                MAX_WAITING_TIME / 1000));
      }
    }
    if (taskExecutionPool != null) {
      this.taskExecutionPool.shutdownNow();
      if (!this.taskExecutionPool.awaitTermination(MAX_WAITING_TIME, TimeUnit.MILLISECONDS)) {
        throw new InterruptedException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_HAS_BEEN_WAITING_OVER_S_SECONDS_FOR_ALL_COMPACTION_TASKS_87E1B82E,
                MAX_WAITING_TIME / 1000));
      }
    }
    initThreadPool();
    finishedTaskNum.set(0);
    clearCandidateQueues();
    init = true;
    stopAllCompactionWorker = false;
    logger.info(StorageEngineMessages.COMPACTION_TASK_MANAGER_STARTED);
  }

  @TestOnly
  public void clearCandidateQueue() {
    clearCandidateQueues();
  }

  @TestOnly
  public Future<CompactionTaskSummary> getCompactionTaskFutureMayBlock(AbstractCompactionTask task)
      throws InterruptedException, TimeoutException {
    String regionWithDatabase =
        getDatabaseWithRegionId(task.getDatabaseName(), task.getDataRegionId());
    long startTime = System.currentTimeMillis();
    while (!databaseTasks.containsKey(regionWithDatabase)
        || !databaseTasks.get(regionWithDatabase).containsKey(task)) {
      Thread.sleep(10);
      if (System.currentTimeMillis() - startTime > 20_000) {
        throw new TimeoutException(StorageEngineMessages.TIMEOUT_WAITING_TASK_FUTURE);
      }
    }
    return databaseTasks.get(regionWithDatabase).get(task);
  }
}
