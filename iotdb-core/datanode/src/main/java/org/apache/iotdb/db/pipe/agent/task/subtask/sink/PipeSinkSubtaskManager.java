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

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.agent.task.subtask.PipeSubtask;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSinkRuntimeEnvironment;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.execution.PipeSinkSubtaskExecutor;
import org.apache.iotdb.db.pipe.consensus.IoTConsensusV2SubtaskExecutor;
import org.apache.iotdb.db.pipe.consensus.ReplicateProgressDataNodeManager;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

public class PipeSinkSubtaskManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeSinkSubtaskManager.class);

  private static final String FAILED_TO_DEREGISTER_EXCEPTION_MESSAGE =
      DataNodePipeMessages
          .MESSAGE_FAILED_TO_DEREGISTER_PIPECONNECTORSUBTASK_NO_SUCH_SUBTASK_6702FB4D;

  private final Object pipeSinkSubtaskMapLock = new Object();

  private final Map<PipeSinkSubtaskKey, List<PipeSinkSubtaskLifeCycle>>
      pipeSinkSubtaskKey2SubtaskLifeCycleMap = new HashMap<>();

  private final Map<PipeSinkSubtaskKey, Map<Integer, Integer>>
      pipeSinkSubtaskKey2RegionRegistrationCountMap = new HashMap<>();

  private final ConcurrentHashMap<PipeSinkSubtaskKey, LockReference> pipeSinkSubtaskKey2LockMap =
      new ConcurrentHashMap<>();

  public String register(
      final Supplier<? extends PipeSinkSubtaskExecutor> executorSupplier,
      final PipeParameters pipeSinkParameters,
      final PipeTaskSinkRuntimeEnvironment environment) {
    final String connectorKey = getConnectorKey(pipeSinkParameters);
    final String attributeSortedString =
        generateAttributeSortedString(pipeSinkParameters, environment.getRegionId());
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(
            environment.getPipeName(), environment.getCreationTime(), attributeSortedString);

    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      return registerUnderKey(
          executorSupplier,
          pipeSinkParameters,
          environment,
          connectorKey,
          attributeSortedString,
          pipeSinkSubtaskKey);
    }
  }

  private String registerUnderKey(
      final Supplier<? extends PipeSinkSubtaskExecutor> executorSupplier,
      final PipeParameters pipeSinkParameters,
      final PipeTaskSinkRuntimeEnvironment environment,
      final String connectorKey,
      final String attributeSortedString,
      final PipeSinkSubtaskKey pipeSinkSubtaskKey) {
    final boolean isDataRegionSink = isDataRegionSink(environment.getRegionId());
    final int sinkNum = calculateSinkSubtaskNum(pipeSinkParameters, isDataRegionSink, connectorKey);
    boolean realTimeFirst = false;
    final String attributeDisplayString = generateAttributeDisplayString(pipeSinkParameters);
    final Integer metricRegionId =
        isDataRegionSink && PipeSinkConstant.isSerializeByRegionEnabled(pipeSinkParameters)
            ? environment.getRegionId()
            : null;
    if (isDataRegionSink) {
      realTimeFirst =
          pipeSinkParameters.getBooleanOrDefault(
              Arrays.asList(
                  PipeSinkConstant.CONNECTOR_REALTIME_FIRST_KEY,
                  PipeSinkConstant.SINK_REALTIME_FIRST_KEY),
              PipeSinkConstant.CONNECTOR_REALTIME_FIRST_DEFAULT_VALUE);
    }
    final String attributeDisplayStringWithPrefix =
        isDataRegionSink
            ? PipeSinkConstant.isSerializeByRegionEnabled(pipeSinkParameters)
                ? "data_region_" + environment.getRegionId() + "_" + attributeDisplayString
                : "data_" + attributeDisplayString
            : "schema_" + attributeDisplayString;
    environment.setAttributeSortedString(attributeDisplayStringWithPrefix);

    List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
    if (lifeCycles == null) {
      final PipeSinkSubtaskExecutor executor = executorSupplier.get();
      final List<PipeSinkSubtaskLifeCycle> pipeSinkSubtaskLifeCycleList = new ArrayList<>(sinkNum);

      AtomicInteger counter = new AtomicInteger(0);
      // Shared pending queue for all subtasks
      final UnboundedBlockingPendingQueue<Event> pendingQueue =
          realTimeFirst
              ? new PipeRealtimePriorityBlockingQueue()
              : new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());

      if (realTimeFirst) {
        ((PipeRealtimePriorityBlockingQueue) pendingQueue).setOfferTsFileCounter(counter);
      }

      for (int sinkIndex = 0; sinkIndex < sinkNum; sinkIndex++) {
        final String taskID =
            String.format(
                "%s_%s_%s_%s",
                environment.getPipeName(),
                attributeSortedString,
                environment.getCreationTime(),
                sinkIndex);
        environment.setSinkTaskId(taskID);

        final PipeConnector pipeSink =
            isDataRegionSink
                ? PipeDataNodeAgent.plugin().dataRegion().reflectSink(pipeSinkParameters)
                : PipeDataNodeAgent.plugin().schemaRegion().reflectSink(pipeSinkParameters);
        // 1. Construct, validate and customize PipeConnector, and then handshake (create
        // connection) with the target
        try {
          if (pipeSink instanceof IoTDBDataRegionAsyncSink) {
            ((IoTDBDataRegionAsyncSink) pipeSink).setTransferTsFileCounter(counter);
          }
          pipeSink.validate(new PipeParameterValidator(pipeSinkParameters));
          pipeSink.customize(pipeSinkParameters, new PipeTaskRuntimeConfiguration(environment));
          pipeSink.handshake();
        } catch (final Exception e) {
          try {
            pipeSink.close();
          } catch (final Exception closeException) {
            LOGGER.warn(
                DataNodePipeMessages.FAILED_TO_CLOSE_CONNECTOR_AFTER_FAILED_TO, closeException);
          }
          throw new PipeException(
              DataNodePipeMessages.FAILED_TO_CONSTRUCT_PIPECONNECTOR_BECAUSE_OF + e.getMessage(),
              e);
        }

        // 2. Construct PipeConnectorSubtaskLifeCycle to manage PipeConnectorSubtask's life cycle
        final PipeSinkSubtask pipeSinkSubtask =
            new PipeSinkSubtask(
                environment.getPipeName(),
                taskID,
                environment.getCreationTime(),
                attributeSortedString,
                attributeDisplayStringWithPrefix,
                PipeSinkSubtask.SINK_METRIC_NAME,
                metricRegionId,
                sinkIndex,
                pendingQueue,
                pipeSink,
                !BuiltinPipePlugin.BUILTIN_SINKS.contains(connectorKey));
        final PipeSinkSubtaskLifeCycle pipeSinkSubtaskLifeCycle =
            new PipeSinkSubtaskLifeCycle(executor, pipeSinkSubtask, pendingQueue);
        pipeSinkSubtaskLifeCycleList.add(pipeSinkSubtaskLifeCycle);
      }

      LOGGER.info(
          DataNodePipeMessages.PIPE_SINK_SUBTASKS_WITH_ATTRIBUTES_IS_BOUNDED,
          PipeSinkSubtask.SINK_METRIC_NAME,
          executor.getWorkingThreadName(),
          executor.getCallbackThreadName());
      synchronized (pipeSinkSubtaskMapLock) {
        pipeSinkSubtaskKey2SubtaskLifeCycleMap.put(
            pipeSinkSubtaskKey, pipeSinkSubtaskLifeCycleList);
      }
      lifeCycles = pipeSinkSubtaskLifeCycleList;
    }

    for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
      lifeCycle.register();
    }

    registerPipeEventCommitter(pipeSinkSubtaskKey, environment.getRegionId(), connectorKey);

    return attributeSortedString;
  }

  public void deregister(
      final String pipeName,
      final long creationTime,
      final int regionId,
      final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      // Shall not be empty
      final PipeSinkSubtaskExecutor executor = lifeCycles.get(0).executor;

      final CommitterKey committerKey =
          PipeEventCommitManager.getInstance().getCommitterKey(pipeName, creationTime, regionId);

      lifeCycles.removeIf(o -> o.deregister(committerKey));

      deregisterPipeEventCommitter(pipeSinkSubtaskKey, regionId);

      if (lifeCycles.isEmpty()) {
        synchronized (pipeSinkSubtaskMapLock) {
          pipeSinkSubtaskKey2SubtaskLifeCycleMap.remove(pipeSinkSubtaskKey);
        }
        // The IoTConsensusV2 executor is owned by the node-wide global component container and is
        // shared by all consensus pipes. A single pipe must not shut it down for the others.
        if (!(executor instanceof IoTConsensusV2SubtaskExecutor)) {
          executor.shutdown();
          LOGGER.info(
              DataNodePipeMessages.THE_EXECUTOR_AND_HAS_BEEN_SUCCESSFULLY_SHUTDOWN,
              executor.getWorkingThreadName(),
              executor.getCallbackThreadName());
        }
      }

      // Reset IoTV2 replicate index to prevent index jumps. Do this when a consensus pipe no longer
      // replicates data, since extractor and processor are already dropped now.
      ReplicateProgressDataNodeManager.resetReplicateIndexForIoTV2(pipeName);
    }
  }

  public void start(
      final String pipeName, final long creationTime, final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    final List<PipeSinkSubtaskLifeCycle> lifeCycles;
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> registeredLifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (registeredLifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      lifeCycles = new ArrayList<>(registeredLifeCycles);
      startLifeCycles(lifeCycles);
    }

    awaitFirstExecution(pipeSinkSubtaskKey, lifeCycles);
  }

  private void startLifeCycles(final List<PipeSinkSubtaskLifeCycle> lifeCycles) {
    final List<PipeSinkSubtaskLifeCycle> startedLifeCycles = new ArrayList<>();
    try {
      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.start();
        startedLifeCycles.add(lifeCycle);
      }
    } catch (final RuntimeException | Error e) {
      stopLifeCycles(startedLifeCycles, e);
      throw e;
    }
  }

  private void awaitFirstExecution(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey,
      final List<PipeSinkSubtaskLifeCycle> lifeCycles) {
    try {
      final long deadlineNanos =
          System.nanoTime()
              + TimeUnit.MILLISECONDS.toNanos(PipeSubtask.getFirstExecutionTimeoutInMs());
      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.awaitFirstExecution(
            Math.max(0L, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      final PipeException failure = new PipeException(e.getMessage(), e);
      stopLifeCycles(pipeSinkSubtaskKey, lifeCycles, failure);
      throw failure;
    } catch (final RuntimeException | Error e) {
      stopLifeCycles(pipeSinkSubtaskKey, lifeCycles, e);
      throw e;
    }
  }

  private void stopLifeCycles(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey,
      final List<PipeSinkSubtaskLifeCycle> lifeCycles,
      final Throwable failure) {
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> registeredLifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (registeredLifeCycles == null) {
        return;
      }

      final List<PipeSinkSubtaskLifeCycle> activeLifeCycles = new ArrayList<>();
      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        if (registeredLifeCycles.contains(lifeCycle)) {
          activeLifeCycles.add(lifeCycle);
        }
      }
      stopLifeCycles(activeLifeCycles, failure);
    }
  }

  private void stopLifeCycles(
      final List<PipeSinkSubtaskLifeCycle> lifeCycles, final Throwable failure) {
    for (int i = lifeCycles.size() - 1; i >= 0; --i) {
      try {
        lifeCycles.get(i).stop();
      } catch (final RuntimeException | Error stopException) {
        if (stopException != failure) {
          failure.addSuppressed(stopException);
        }
      }
    }
  }

  /**
   * @deprecated Use {@link #start(String, long, String)} to identify the pipe explicitly.
   */
  @Deprecated
  public void start(final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        getUniquePipeSinkSubtaskKey(attributeSortedString);
    if (pipeSinkSubtaskKey == null) {
      throwNoSuchSubtaskException(
          new PipeSinkSubtaskKey(null, Long.MIN_VALUE, attributeSortedString));
    }

    final List<PipeSinkSubtaskLifeCycle> lifeCycles;
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      if (!pipeSinkSubtaskKey.equals(getUniquePipeSinkSubtaskKey(attributeSortedString))) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }
      final List<PipeSinkSubtaskLifeCycle> registeredLifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (registeredLifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      lifeCycles = new ArrayList<>(registeredLifeCycles);
      startLifeCycles(lifeCycles);
    }
    awaitFirstExecution(pipeSinkSubtaskKey, lifeCycles);
  }

  public void stop(
      final String pipeName, final long creationTime, final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.stop();
      }
    }
  }

  public void discardReceiverRuntimeSessions(
      final String attributeSortedString, final String pipeName, final long creationTime) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.discardReceiverRuntimeSessions(pipeName, creationTime);
      }
    }
  }

  public void registerReceiverRuntimeSessions(
      final String attributeSortedString, final String pipeName, final long creationTime) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.registerReceiverRuntimeSessions(pipeName, creationTime);
      }
    }
  }

  /**
   * @deprecated Use {@link #stop(String, long, String)} to identify the pipe explicitly.
   */
  @Deprecated
  public void stop(final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        getUniquePipeSinkSubtaskKey(attributeSortedString);
    if (pipeSinkSubtaskKey == null) {
      throwNoSuchSubtaskException(
          new PipeSinkSubtaskKey(null, Long.MIN_VALUE, attributeSortedString));
    }

    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      if (!pipeSinkSubtaskKey.equals(getUniquePipeSinkSubtaskKey(attributeSortedString))) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throwNoSuchSubtaskException(pipeSinkSubtaskKey);
      }

      for (final PipeSinkSubtaskLifeCycle lifeCycle : lifeCycles) {
        lifeCycle.stop();
      }
    }
  }

  public UnboundedBlockingPendingQueue<Event> getPipeSinkPendingQueue(
      final String pipeName, final long creationTime, final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(pipeName, creationTime, attributeSortedString);
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throw new PipeException(
            DataNodePipeMessages.FAILED_TO_GET_PENDINGQUEUE_NO_SUCH_SUBTASK
                + PipeSinkSubtask.SINK_METRIC_NAME);
      }

      // All subtasks share the same pending queue
      return lifeCycles.get(0).getPendingQueue();
    }
  }

  /**
   * @deprecated Use {@link #getPipeSinkPendingQueue(String, long, String)} to identify the pipe
   *     explicitly.
   */
  @Deprecated
  public UnboundedBlockingPendingQueue<Event> getPipeSinkPendingQueue(
      final String attributeSortedString) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        getUniquePipeSinkSubtaskKey(attributeSortedString);
    if (pipeSinkSubtaskKey == null) {
      throw new PipeException(
          DataNodePipeMessages.FAILED_TO_GET_PENDINGQUEUE_NO_SUCH_SUBTASK
              + PipeSinkSubtask.SINK_METRIC_NAME);
    }

    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      if (!pipeSinkSubtaskKey.equals(getUniquePipeSinkSubtaskKey(attributeSortedString))) {
        throw new PipeException(
            DataNodePipeMessages.FAILED_TO_GET_PENDINGQUEUE_NO_SUCH_SUBTASK
                + PipeSinkSubtask.SINK_METRIC_NAME);
      }
      final List<PipeSinkSubtaskLifeCycle> lifeCycles = getLifeCycles(pipeSinkSubtaskKey);
      if (lifeCycles == null) {
        throw new PipeException(
            DataNodePipeMessages.FAILED_TO_GET_PENDINGQUEUE_NO_SUCH_SUBTASK
                + PipeSinkSubtask.SINK_METRIC_NAME);
      }

      return lifeCycles.get(0).getPendingQueue();
    }
  }

  public boolean hasRegisteredSubtasks(
      final String pipeName,
      final long creationTime,
      final PipeParameters pipeSinkParameters,
      final int regionId) {
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        new PipeSinkSubtaskKey(
            pipeName, creationTime, generateAttributeSortedString(pipeSinkParameters, regionId));
    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      return getLifeCycles(pipeSinkSubtaskKey) != null;
    }
  }

  /**
   * @deprecated Use {@link #hasRegisteredSubtasks(String, long, PipeParameters, int)} to identify
   *     the pipe explicitly.
   */
  @Deprecated
  public boolean hasRegisteredSubtasks(
      final PipeParameters pipeSinkParameters, final int regionId) {
    final String attributeSortedString =
        generateAttributeSortedString(pipeSinkParameters, regionId);
    final PipeSinkSubtaskKey pipeSinkSubtaskKey =
        getUniquePipeSinkSubtaskKey(attributeSortedString);
    if (pipeSinkSubtaskKey == null) {
      return false;
    }

    try (final PipeSinkSubtaskKeyLock ignored = lockPipeSinkSubtaskKey(pipeSinkSubtaskKey)) {
      return pipeSinkSubtaskKey.equals(getUniquePipeSinkSubtaskKey(attributeSortedString))
          && getLifeCycles(pipeSinkSubtaskKey) != null;
    }
  }

  public static int calculateSinkSubtaskNum(
      final PipeParameters pipeSinkParameters, final int regionId) {
    final String connectorKey = getConnectorKey(pipeSinkParameters);
    return calculateSinkSubtaskNum(pipeSinkParameters, isDataRegionSink(regionId), connectorKey);
  }

  public static String generateAttributeSortedString(
      final PipeParameters pipeSinkParameters, final int regionId) {
    final String attributeSortedString = generateAttributeSortedString(pipeSinkParameters);
    if (isDataRegionSink(regionId)) {
      return PipeSinkConstant.isSerializeByRegionEnabled(pipeSinkParameters)
          ? "data_region_" + regionId + "_" + attributeSortedString
          : "data_" + attributeSortedString;
    }
    return "schema_" + attributeSortedString;
  }

  private static String getConnectorKey(final PipeParameters pipeSinkParameters) {
    return PipeSinkConstant.getConnectorOrSinkNameWithDefault(pipeSinkParameters).toLowerCase();
  }

  private static boolean isDataRegionSink(final int regionId) {
    return StorageEngine.getInstance().getAllDataRegionIds().contains(new DataRegionId(regionId))
        || PipeRuntimeMeta.isSourceExternal(regionId);
  }

  private static int calculateSinkSubtaskNum(
      final PipeParameters pipeSinkParameters,
      final boolean isDataRegionSink,
      final String connectorKey) {
    if (!isDataRegionSink) {
      // Do not allow parallel tasks for schema region connectors to avoid the potential disorder of
      // the schema region data transfer.
      return 1;
    }
    if (PipeSinkConstant.isSerializeByRegionEnabled(pipeSinkParameters)) {
      return 1;
    }
    return pipeSinkParameters.getIntOrDefault(
        Arrays.asList(
            PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY,
            PipeSinkConstant.SINK_IOTDB_PARALLEL_TASKS_KEY),
        PipeSinkConstant.SINGLE_THREAD_DEFAULT_SINK.contains(connectorKey)
            ? 1
            : PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_DEFAULT_VALUE);
  }

  private static String generateAttributeSortedString(
      final PipeParameters pipeConnectorParameters) {
    final TreeMap<String, String> sortedStringSourceMap =
        new TreeMap<>(pipeConnectorParameters.getAttribute());
    sortedStringSourceMap.remove(SystemConstant.RESTART_OR_NEWLY_ADDED_KEY);
    return sortedStringSourceMap.toString();
  }

  /** Attribute string for the sink runtime environment with known sensitive attributes removed. */
  static String generateAttributeDisplayString(final PipeParameters pipeConnectorParameters) {
    final TreeMap<String, String> filteredAttributes =
        new TreeMap<>(pipeConnectorParameters.getAttribute());
    filteredAttributes.remove(SystemConstant.RESTART_OR_NEWLY_ADDED_KEY);
    filteredAttributes.keySet().removeIf(PipeParameters.ValueHider::isHiddenKey);
    return filteredAttributes.toString();
  }

  private List<PipeSinkSubtaskLifeCycle> getLifeCycles(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey) {
    synchronized (pipeSinkSubtaskMapLock) {
      return pipeSinkSubtaskKey2SubtaskLifeCycleMap.get(pipeSinkSubtaskKey);
    }
  }

  private void registerPipeEventCommitter(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey, final int regionId, final String connectorKey) {
    synchronized (pipeSinkSubtaskMapLock) {
      final Map<Integer, Integer> regionRegistrationCounts =
          pipeSinkSubtaskKey2RegionRegistrationCountMap.computeIfAbsent(
              pipeSinkSubtaskKey, ignored -> new HashMap<>());
      final int registrationCount = regionRegistrationCounts.getOrDefault(regionId, 0);
      if (registrationCount == 0) {
        PipeEventCommitManager.getInstance()
            .register(
                pipeSinkSubtaskKey.pipeName,
                pipeSinkSubtaskKey.creationTime,
                regionId,
                connectorKey);
      }
      regionRegistrationCounts.put(regionId, registrationCount + 1);
    }
  }

  private void deregisterPipeEventCommitter(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey, final int regionId) {
    synchronized (pipeSinkSubtaskMapLock) {
      final Map<Integer, Integer> regionRegistrationCounts =
          pipeSinkSubtaskKey2RegionRegistrationCountMap.get(pipeSinkSubtaskKey);
      final Integer registrationCount =
          regionRegistrationCounts == null ? null : regionRegistrationCounts.get(regionId);
      if (registrationCount == null || registrationCount <= 0) {
        throw new IllegalStateException();
      }
      if (registrationCount == 1) {
        regionRegistrationCounts.remove(regionId);
        if (regionRegistrationCounts.isEmpty()) {
          pipeSinkSubtaskKey2RegionRegistrationCountMap.remove(pipeSinkSubtaskKey);
        }
        PipeEventCommitManager.getInstance()
            .deregister(pipeSinkSubtaskKey.pipeName, pipeSinkSubtaskKey.creationTime, regionId);
      } else {
        regionRegistrationCounts.put(regionId, registrationCount - 1);
      }
    }
  }

  private PipeSinkSubtaskKeyLock lockPipeSinkSubtaskKey(
      final PipeSinkSubtaskKey pipeSinkSubtaskKey) {
    final LockReference lockReference =
        pipeSinkSubtaskKey2LockMap.compute(
            pipeSinkSubtaskKey,
            (ignoredKey, existingLockReference) -> {
              final LockReference lockReferenceToUse =
                  existingLockReference == null ? new LockReference() : existingLockReference;
              lockReferenceToUse.referenceCount++;
              return lockReferenceToUse;
            });
    lockReference.lock.lock();
    return new PipeSinkSubtaskKeyLock(pipeSinkSubtaskKey, lockReference);
  }

  private final class PipeSinkSubtaskKeyLock implements AutoCloseable {

    private final PipeSinkSubtaskKey pipeSinkSubtaskKey;
    private final LockReference lockReference;

    private PipeSinkSubtaskKeyLock(
        final PipeSinkSubtaskKey pipeSinkSubtaskKey, final LockReference lockReference) {
      this.pipeSinkSubtaskKey = pipeSinkSubtaskKey;
      this.lockReference = lockReference;
    }

    @Override
    public void close() {
      lockReference.lock.unlock();
      pipeSinkSubtaskKey2LockMap.computeIfPresent(
          pipeSinkSubtaskKey,
          (ignoredKey, currentLockReference) -> {
            if (currentLockReference != lockReference) {
              throw new IllegalStateException();
            }
            currentLockReference.referenceCount--;
            return currentLockReference.referenceCount == 0 ? null : currentLockReference;
          });
    }
  }

  private static final class LockReference {

    private final ReentrantLock lock = new ReentrantLock();
    private int referenceCount;
  }

  private void throwNoSuchSubtaskException(final PipeSinkSubtaskKey pipeSinkSubtaskKey) {
    throw new PipeException(
        FAILED_TO_DEREGISTER_EXCEPTION_MESSAGE + PipeSinkSubtask.SINK_METRIC_NAME);
  }

  private PipeSinkSubtaskKey getUniquePipeSinkSubtaskKey(final String attributeSortedString) {
    synchronized (pipeSinkSubtaskMapLock) {
      PipeSinkSubtaskKey matchedKey = null;
      for (final PipeSinkSubtaskKey key : pipeSinkSubtaskKey2SubtaskLifeCycleMap.keySet()) {
        if (!Objects.equals(attributeSortedString, key.attributeSortedString)) {
          continue;
        }
        if (matchedKey != null) {
          throw new PipeException(
              DataNodePipeMessages
                  .EXCEPTION_MULTIPLE_PIPES_MATCH_THE_REQUESTED_SINK_SUBTASK_USE_THE_PIPE_SPECIFIC_PIPESINKSUBTASKMANAGER_API_C180D94C);
        }
        matchedKey = key;
      }
      return matchedKey;
    }
  }

  private static final class PipeSinkSubtaskKey {

    private final String pipeName;
    private final long creationTime;
    private final String attributeSortedString;

    private PipeSinkSubtaskKey(
        final String pipeName, final long creationTime, final String attributeSortedString) {
      this.pipeName = pipeName;
      this.creationTime = creationTime;
      this.attributeSortedString = attributeSortedString;
    }

    @Override
    public boolean equals(final Object object) {
      if (this == object) {
        return true;
      }
      if (!(object instanceof PipeSinkSubtaskKey)) {
        return false;
      }
      final PipeSinkSubtaskKey that = (PipeSinkSubtaskKey) object;
      return creationTime == that.creationTime
          && Objects.equals(pipeName, that.pipeName)
          && Objects.equals(attributeSortedString, that.attributeSortedString);
    }

    @Override
    public int hashCode() {
      return Objects.hash(pipeName, creationTime, attributeSortedString);
    }
  }

  /////////////////////////  Singleton Instance Holder  /////////////////////////

  private PipeSinkSubtaskManager() {
    // Do nothing
  }

  private static class PipeSubtaskManagerHolder {
    private static final PipeSinkSubtaskManager INSTANCE = new PipeSinkSubtaskManager();
  }

  public static PipeSinkSubtaskManager instance() {
    return PipeSubtaskManagerHolder.INSTANCE;
  }
}
