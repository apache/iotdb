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

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.agent.task.subtask.PipeAbstractSinkSubtask;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSinkRuntimeEnvironment;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.execution.PipeSinkSubtaskExecutor;
import org.apache.iotdb.db.pipe.consensus.IoTConsensusV2SubtaskExecutor;
import org.apache.iotdb.db.pipe.metric.schema.PipeSchemaRegionSinkMetrics;
import org.apache.iotdb.db.pipe.metric.sink.PipeDataRegionSinkMetrics;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class PipeSinkSubtaskManagerTest {

  @Test
  public void testRegisterDoesNotReplaceExistingEventCommitter() throws Exception {
    PipeDataNodeAgent.task();

    final String pipeName = "repeat_register_" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final int regionId = -1;
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.DO_NOTHING_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "1");
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeSinkSubtaskManager manager = PipeSinkSubtaskManager.instance();
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    final String attributeSortedString =
        PipeSinkSubtaskManager.generateAttributeSortedString(parameters, regionId);
    int registrationCount = 0;
    try {
      manager.register(
          PipeSinkSubtaskExecutor::new,
          parameters,
          new PipeTaskSinkRuntimeEnvironment(pipeName, creationTime, regionId));
      registrationCount++;
      final CommitterKey committerKey =
          commitManager.getCommitterKey(pipeName, creationTime, regionId);
      final Object originalCommitter = getEventCommitter(commitManager, committerKey);

      manager.register(
          PipeSinkSubtaskExecutor::new,
          parameters,
          new PipeTaskSinkRuntimeEnvironment(pipeName, creationTime, regionId));
      registrationCount++;

      Assert.assertNotNull(originalCommitter);
      Assert.assertSame(originalCommitter, getEventCommitter(commitManager, committerKey));

      manager.deregister(pipeName, creationTime, regionId, attributeSortedString);
      registrationCount--;
      Assert.assertSame(originalCommitter, getEventCommitter(commitManager, committerKey));
    } finally {
      for (int registrationIndex = 0; registrationIndex < registrationCount; registrationIndex++) {
        manager.deregister(pipeName, creationTime, regionId, attributeSortedString);
      }
    }
  }

  @Test
  public void testFailedRegistrationDoesNotRegisterEventCommitter() throws Exception {
    PipeDataNodeAgent.task();

    final String pipeName = "failed_register_" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final int regionId = -1;
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.WRITE_BACK_CONNECTOR.getPipePluginName());
    attributes.put("connector.database", "a.b");
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeSinkSubtaskManager manager = PipeSinkSubtaskManager.instance();
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();
    final String attributeSortedString =
        PipeSinkSubtaskManager.generateAttributeSortedString(parameters, regionId);
    final CommitterKey committerKey =
        commitManager.getCommitterKey(pipeName, creationTime, regionId);

    try {
      Assert.assertThrows(
          PipeException.class,
          () ->
              manager.register(
                  PipeSinkSubtaskExecutor::new,
                  parameters,
                  new PipeTaskSinkRuntimeEnvironment(pipeName, creationTime, regionId)));

      Assert.assertNull(getEventCommitter(commitManager, committerKey));
      Assert.assertFalse(hasRegionRegistrationCountForPipe(manager, pipeName));
    } finally {
      if (manager.hasRegisteredSubtasks(pipeName, creationTime, parameters, regionId)) {
        manager.deregister(pipeName, creationTime, regionId, attributeSortedString);
      } else if (getEventCommitter(commitManager, committerKey) != null) {
        commitManager.deregister(pipeName, creationTime, regionId);
      }
      removeRegionRegistrationCountForPipe(manager, pipeName);
    }
  }

  private Object getEventCommitter(
      final PipeEventCommitManager commitManager, final CommitterKey committerKey)
      throws ReflectiveOperationException {
    final Field eventCommitterMapField =
        PipeEventCommitManager.class.getDeclaredField("eventCommitterMap");
    eventCommitterMapField.setAccessible(true);
    return ((Map<?, ?>) eventCommitterMapField.get(commitManager)).get(committerKey);
  }

  private boolean hasRegionRegistrationCountForPipe(
      final PipeSinkSubtaskManager manager, final String pipeName)
      throws ReflectiveOperationException {
    return getRegionRegistrationCountMap(manager).keySet().stream()
        .anyMatch(key -> pipeName.equals(getPipeName(key)));
  }

  private void removeRegionRegistrationCountForPipe(
      final PipeSinkSubtaskManager manager, final String pipeName)
      throws ReflectiveOperationException {
    getRegionRegistrationCountMap(manager)
        .keySet()
        .removeIf(key -> pipeName.equals(getPipeName(key)));
  }

  private Map<?, ?> getRegionRegistrationCountMap(final PipeSinkSubtaskManager manager)
      throws ReflectiveOperationException {
    final Field registrationCountMapField =
        PipeSinkSubtaskManager.class.getDeclaredField(
            "pipeSinkSubtaskKey2RegionRegistrationCountMap");
    registrationCountMapField.setAccessible(true);
    return (Map<?, ?>) registrationCountMapField.get(manager);
  }

  private String getPipeName(final Object pipeSinkSubtaskKey) {
    try {
      final Field pipeNameField = pipeSinkSubtaskKey.getClass().getDeclaredField("pipeName");
      pipeNameField.setAccessible(true);
      return (String) pipeNameField.get(pipeSinkSubtaskKey);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  public void testSubtasksAreSharedOnlyWithinSamePipe() throws Exception {
    // Initialize the task agent used by PipeEventCommitManager before registering subtasks.
    PipeDataNodeAgent.task();

    final String firstPipeName = "firstPipe";
    final String secondPipeName = "secondPipe";
    final long creationTime = 1L;
    final int firstRegionId = -1;
    final int secondRegionId = -2;
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.DO_NOTHING_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "1");
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeSinkSubtaskManager manager = PipeSinkSubtaskManager.instance();
    final PipeEventCommitManager commitManager = PipeEventCommitManager.getInstance();

    boolean firstRegionRegistered = false;
    boolean secondRegionRegistered = false;
    boolean secondPipeRegistered = false;
    try {
      final String firstPipeSubtaskId =
          manager.register(
              PipeSinkSubtaskExecutor::new,
              parameters,
              new PipeTaskSinkRuntimeEnvironment(firstPipeName, creationTime, firstRegionId));
      firstRegionRegistered = true;
      final String firstPipeSecondRegionSubtaskId =
          manager.register(
              PipeSinkSubtaskExecutor::new,
              parameters,
              new PipeTaskSinkRuntimeEnvironment(firstPipeName, creationTime, secondRegionId));
      secondRegionRegistered = true;
      Assert.assertNotNull(
          getEventCommitter(
              commitManager,
              commitManager.getCommitterKey(firstPipeName, creationTime, firstRegionId)));
      Assert.assertNotNull(
          getEventCommitter(
              commitManager,
              commitManager.getCommitterKey(firstPipeName, creationTime, secondRegionId)));
      final UnboundedBlockingPendingQueue<Event> firstPipeQueue =
          manager.getPipeSinkPendingQueue(firstPipeName, creationTime, firstPipeSubtaskId);
      Assert.assertSame(firstPipeQueue, manager.getPipeSinkPendingQueue(firstPipeSubtaskId));
      Assert.assertTrue(manager.hasRegisteredSubtasks(parameters, firstRegionId));

      final String secondPipeSubtaskId =
          manager.register(
              PipeSinkSubtaskExecutor::new,
              parameters,
              new PipeTaskSinkRuntimeEnvironment(secondPipeName, creationTime, firstRegionId));
      secondPipeRegistered = true;

      Assert.assertSame(
          firstPipeQueue,
          manager.getPipeSinkPendingQueue(
              firstPipeName, creationTime, firstPipeSecondRegionSubtaskId));
      Assert.assertNotSame(
          firstPipeQueue,
          manager.getPipeSinkPendingQueue(secondPipeName, creationTime, secondPipeSubtaskId));
      Assert.assertThrows(
          PipeException.class, () -> manager.getPipeSinkPendingQueue(firstPipeSubtaskId));
      Assert.assertThrows(
          PipeException.class, () -> manager.hasRegisteredSubtasks(parameters, firstRegionId));
      Assert.assertThrows(PipeException.class, () -> manager.start(firstPipeSubtaskId));
      Assert.assertThrows(PipeException.class, () -> manager.stop(firstPipeSubtaskId));
    } finally {
      if (secondRegionRegistered) {
        manager.deregister(
            firstPipeName,
            creationTime,
            secondRegionId,
            PipeSinkSubtaskManager.generateAttributeSortedString(parameters, secondRegionId));
      }
      if (firstRegionRegistered) {
        manager.deregister(
            firstPipeName,
            creationTime,
            firstRegionId,
            PipeSinkSubtaskManager.generateAttributeSortedString(parameters, firstRegionId));
      }
      if (secondPipeRegistered) {
        manager.deregister(
            secondPipeName,
            creationTime,
            firstRegionId,
            PipeSinkSubtaskManager.generateAttributeSortedString(parameters, firstRegionId));
      }
    }
  }

  @Test
  public void testDeregisterForOnePipeDoesNotBlockAnotherPipe() throws Exception {
    PipeDataNodeAgent.task();

    final String pipeNamePrefix = "lockIsolationPipe_" + System.nanoTime();
    final String firstPipeName = pipeNamePrefix + "_first";
    final String secondPipeName = pipeNamePrefix + "_second";
    final long creationTime = 1L;
    final int regionId = -1;
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.DO_NOTHING_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "1");
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeSinkSubtaskManager manager = PipeSinkSubtaskManager.instance();
    final IoTConsensusV2SubtaskExecutor sharedExecutor = new IoTConsensusV2SubtaskExecutor();
    final ExecutorService executorService = Executors.newFixedThreadPool(2);

    boolean firstPipeRegistered = false;
    boolean firstPipeDeregistered = false;
    boolean secondPipeRegistered = false;
    boolean secondPipeStarted = false;
    boolean secondPipeStopped = false;
    Future<?> deregisterFuture = null;
    Future<?> stopFuture = null;
    final CountDownLatch allowCloseToFinish = new CountDownLatch(1);
    String firstPipeSubtaskId = null;
    String secondPipeSubtaskId = null;

    try {
      firstPipeSubtaskId =
          manager.register(
              () -> sharedExecutor,
              parameters,
              new PipeTaskSinkRuntimeEnvironment(firstPipeName, creationTime, regionId));
      firstPipeRegistered = true;
      secondPipeSubtaskId =
          manager.register(
              () -> sharedExecutor,
              parameters,
              new PipeTaskSinkRuntimeEnvironment(secondPipeName, creationTime, regionId));
      secondPipeRegistered = true;

      manager.start(secondPipeName, creationTime, secondPipeSubtaskId);
      secondPipeStarted = true;

      final String firstPipeSubtaskIdForTasks = firstPipeSubtaskId;
      final String secondPipeSubtaskIdForTasks = secondPipeSubtaskId;
      final PipeSinkSubtaskLifeCycle firstPipeLifeCycle =
          getLifeCycleForPipe(manager, firstPipeName);
      Assert.assertSame(sharedExecutor, firstPipeLifeCycle.executor);
      Assert.assertSame(sharedExecutor, getLifeCycleForPipe(manager, secondPipeName).executor);
      final PipeConnector blockingConnector = Mockito.mock(PipeConnector.class);
      final CountDownLatch closeStarted = new CountDownLatch(1);
      Mockito.doAnswer(
              invocation -> {
                closeStarted.countDown();
                Assert.assertTrue(allowCloseToFinish.await(10, TimeUnit.SECONDS));
                return null;
              })
          .when(blockingConnector)
          .close();
      final Field outputPipeSinkField =
          Arrays.stream(PipeAbstractSinkSubtask.class.getDeclaredFields())
              .filter(field -> field.getType() == PipeConnector.class)
              .findFirst()
              .orElseThrow();
      outputPipeSinkField.setAccessible(true);
      outputPipeSinkField.set(firstPipeLifeCycle.getSubtask(), blockingConnector);

      deregisterFuture =
          executorService.submit(
              () ->
                  manager.deregister(
                      firstPipeName, creationTime, regionId, firstPipeSubtaskIdForTasks));
      Assert.assertTrue(closeStarted.await(5, TimeUnit.SECONDS));

      stopFuture =
          executorService.submit(
              () -> manager.stop(secondPipeName, creationTime, secondPipeSubtaskIdForTasks));
      stopFuture.get(5, TimeUnit.SECONDS);
      secondPipeStopped = true;
      Assert.assertEquals(1L, allowCloseToFinish.getCount());

      allowCloseToFinish.countDown();
      deregisterFuture.get(5, TimeUnit.SECONDS);
      firstPipeDeregistered = true;
    } finally {
      allowCloseToFinish.countDown();
      if (deregisterFuture != null) {
        try {
          deregisterFuture.get(5, TimeUnit.SECONDS);
          firstPipeDeregistered = true;
        } catch (final Exception ignored) {
        }
      }
      if (stopFuture != null) {
        try {
          stopFuture.get(5, TimeUnit.SECONDS);
          secondPipeStopped = true;
        } catch (final Exception ignored) {
        }
      }
      executorService.shutdownNow();

      if (secondPipeRegistered) {
        if (secondPipeStarted && !secondPipeStopped) {
          manager.stop(secondPipeName, creationTime, secondPipeSubtaskId);
        }
        manager.deregister(secondPipeName, creationTime, regionId, secondPipeSubtaskId);
      }
      if (firstPipeRegistered && !firstPipeDeregistered) {
        manager.deregister(firstPipeName, creationTime, regionId, firstPipeSubtaskId);
      }
      sharedExecutor.shutdown();
    }
  }

  private PipeSinkSubtaskLifeCycle getLifeCycleForPipe(
      final PipeSinkSubtaskManager manager, final String pipeName)
      throws ReflectiveOperationException {
    final Field lifeCycleMapField =
        PipeSinkSubtaskManager.class.getDeclaredField("pipeSinkSubtaskKey2SubtaskLifeCycleMap");
    lifeCycleMapField.setAccessible(true);
    final Map<?, ?> lifeCycleMap = (Map<?, ?>) lifeCycleMapField.get(manager);

    for (final Map.Entry<?, ?> entry : lifeCycleMap.entrySet()) {
      final Field pipeNameField = entry.getKey().getClass().getDeclaredField("pipeName");
      pipeNameField.setAccessible(true);
      if (pipeName.equals(pipeNameField.get(entry.getKey()))) {
        return (PipeSinkSubtaskLifeCycle) ((List<?>) entry.getValue()).get(0);
      }
    }

    throw new IllegalStateException();
  }

  @Test
  public void testGenerateAttributeSortedStringUsesSerializeByRegionAndIgnoresRestartFlag() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("z", "1");
    attributes.put("a", "2");
    attributes.put(SystemConstant.RESTART_OR_NEWLY_ADDED_KEY, Boolean.TRUE.toString());

    Assert.assertEquals(
        "data_{a=2, z=1}",
        PipeSinkSubtaskManager.generateAttributeSortedString(
            new PipeParameters(new HashMap<>(attributes)), -1));

    attributes.put(PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.TRUE.toString());
    Assert.assertEquals(
        "data_region_-1_{a=2, connector.serialize-by-region=true, z=1}",
        PipeSinkSubtaskManager.generateAttributeSortedString(
            new PipeParameters(new HashMap<>(attributes)), -1));
  }

  @Test
  public void testGenerateAttributeDisplayStringHidesSensitiveAttributes() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("sink.password", "plain-text-password");
    attributes.put("connector.password", "plain-text-connector-password");
    attributes.put("sink.ssl.key-store-pwd", "plain-text-key-store-password");
    attributes.put("sink.user", "root");

    final String displayString =
        PipeSinkSubtaskManager.generateAttributeDisplayString(new PipeParameters(attributes));

    Assert.assertFalse(displayString.contains("plain-text-password"));
    Assert.assertFalse(displayString.contains("plain-text-connector-password"));
    Assert.assertFalse(displayString.contains("plain-text-key-store-password"));
    Assert.assertFalse(displayString.contains("sink.password"));
    Assert.assertFalse(displayString.contains("connector.password"));
    Assert.assertFalse(displayString.contains("sink.ssl.key-store-pwd"));
    Assert.assertTrue(displayString.contains("sink.user=root"));
  }

  @Test
  public void testRegisterUsesFixedSinkMetricName() throws Exception {
    PipeDataNodeAgent.task();

    final String pipeName = "metricLabelPipe" + System.nanoTime();
    final long creationTime = System.nanoTime();
    final int regionId = -1;
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.DO_NOTHING_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "1");
    attributes.put(PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.TRUE.toString());
    attributes.put("sink.password", "synthetic-password-marker");
    final PipeParameters parameters = new PipeParameters(attributes);
    final PipeTaskSinkRuntimeEnvironment environment =
        new PipeTaskSinkRuntimeEnvironment(pipeName, creationTime, regionId);
    final PipeSinkSubtaskManager manager = PipeSinkSubtaskManager.instance();
    boolean registered = false;
    String attributeSortedString = null;

    try {
      attributeSortedString =
          manager.register(PipeSinkSubtaskExecutor::new, parameters, environment);
      registered = true;

      final boolean isSchemaSink = attributeSortedString.startsWith("schema_");
      final Object metrics =
          isSchemaSink
              ? PipeSchemaRegionSinkMetrics.getInstance()
              : PipeDataRegionSinkMetrics.getInstance();
      final String subtaskMapName = isSchemaSink ? "connectorMap" : "sinkMap";
      final Field subtaskMapField = metrics.getClass().getDeclaredField(subtaskMapName);
      subtaskMapField.setAccessible(true);
      final PipeSinkSubtask subtask =
          (PipeSinkSubtask)
              ((Map<?, ?>) subtaskMapField.get(metrics)).get(environment.getSinkTaskId());

      Assert.assertNotNull(subtask);
      Assert.assertEquals(PipeSinkSubtask.SINK_METRIC_NAME, subtask.getMetricName());
      Assert.assertEquals(Integer.valueOf(regionId), subtask.getMetricRegionId());
      final String expectedDisplayString =
          (PipeSinkConstant.isSerializeByRegionEnabled(parameters)
                  ? "data_region_" + regionId + "_"
                  : "data_")
              + PipeSinkSubtaskManager.generateAttributeDisplayString(parameters);
      Assert.assertEquals(expectedDisplayString, subtask.getAttributeDisplayString());
      Assert.assertFalse(subtask.getAttributeDisplayString().contains("synthetic-password-marker"));
      Assert.assertFalse(subtask.getAttributeDisplayString().contains("sink.password"));
      Assert.assertFalse(subtask.getDisplayTaskID().contains("synthetic-password-marker"));
      Assert.assertTrue(subtask.getDisplayTaskID().contains(pipeName));
      Assert.assertTrue(subtask.getDisplayTaskID().contains("_region_" + regionId + "_"));
    } finally {
      if (registered) {
        manager.deregister(pipeName, creationTime, regionId, attributeSortedString);
      }
    }
  }

  @Test
  public void testCalculateSinkSubtaskNumForDataRegionSink() {
    final Map<String, String> parallelAttributes = new HashMap<>();
    parallelAttributes.put(
        PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.FALSE.toString());
    parallelAttributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "3");
    Assert.assertEquals(
        3,
        PipeSinkSubtaskManager.calculateSinkSubtaskNum(new PipeParameters(parallelAttributes), -1));

    final Map<String, String> serializedAttributes = new HashMap<>();
    serializedAttributes.put(
        PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.TRUE.toString());
    serializedAttributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "3");
    Assert.assertEquals(
        1,
        PipeSinkSubtaskManager.calculateSinkSubtaskNum(
            new PipeParameters(serializedAttributes), -1));
  }

  @Test
  public void testCalculateSinkSubtaskNumUsesSingleThreadDefaultSinkAndSchemaRegionLimit() {
    final Map<String, String> singleThreadAttributes = new HashMap<>();
    singleThreadAttributes.put(
        PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.FALSE.toString());
    singleThreadAttributes.put(
        PipeSinkConstant.CONNECTOR_KEY, BuiltinPipePlugin.OPC_DA_SINK.getPipePluginName());
    Assert.assertEquals(
        1,
        PipeSinkSubtaskManager.calculateSinkSubtaskNum(
            new PipeParameters(singleThreadAttributes), -1));

    final Map<String, String> schemaRegionAttributes = new HashMap<>();
    schemaRegionAttributes.put(
        PipeSinkConstant.CONNECTOR_SERIALIZE_BY_REGION_KEY, Boolean.FALSE.toString());
    schemaRegionAttributes.put(PipeSinkConstant.CONNECTOR_IOTDB_PARALLEL_TASKS_KEY, "3");
    Assert.assertEquals(
        1,
        PipeSinkSubtaskManager.calculateSinkSubtaskNum(
            new PipeParameters(schemaRegionAttributes), Integer.MAX_VALUE));
  }
}
