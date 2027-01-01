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

package org.apache.iotdb.db.pipe.agent.task;

import org.apache.iotdb.commons.pipe.agent.task.PipeTask;
import org.apache.iotdb.commons.pipe.agent.task.stage.PipeTaskStage;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.stage.PipeTaskProcessorStage;
import org.apache.iotdb.db.pipe.agent.task.stage.PipeTaskSourceStage;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.pipe.api.PipeExtractor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class PipeDataNodeTask implements PipeTask {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeDataNodeTask.class);

  private final String pipeName;
  private final long creationTime;
  private final int regionId;

  private final PipeTaskStage sourceStage;
  private final PipeTaskStage processorStage;
  private final PipeTaskStage sinkStage;

  private volatile boolean isCompleted = false;

  public PipeDataNodeTask(
      final String pipeName,
      final long creationTime,
      final int regionId,
      final PipeTaskStage sourceStage,
      final PipeTaskStage processorStage,
      final PipeTaskStage sinkStage) {
    this.pipeName = pipeName;
    this.creationTime = creationTime;
    this.regionId = regionId;

    this.sourceStage = sourceStage;
    this.processorStage = processorStage;
    this.sinkStage = sinkStage;

    if (sourceStage instanceof PipeTaskSourceStage pipeTaskSourceStage
        && processorStage instanceof PipeTaskProcessorStage pipeTaskProcessorStage) {
      pipeTaskSourceStage.setSourceStartedCallback(pipeTaskProcessorStage::wakeUpWorker);
    }
  }

  @Override
  public synchronized void create() {
    final long startTime = System.currentTimeMillis();
    sourceStage.create();
    processorStage.create();
    sinkStage.create();
    LOGGER.info(
        DataNodePipeMessages.CREATE_PIPE_DN_TASK_SUCCESSFULLY_WITHIN_MS,
        this,
        System.currentTimeMillis() - startTime);
  }

  @Override
  public synchronized void drop() {
    final long startTime = System.currentTimeMillis();
    PipeDataNodeResourceManager.memory()
        .cancelPendingMemoryAllocations(pipeName, creationTime, regionId);
    sourceStage.drop();
    processorStage.drop();
    sinkStage.drop();
    LOGGER.info(
        DataNodePipeMessages.DROP_PIPE_DN_TASK_SUCCESSFULLY_WITHIN_MS,
        this,
        System.currentTimeMillis() - startTime);
  }

  @Override
  public synchronized void start() {
    final long startTime = System.currentTimeMillis();
    PipeDataNodeResourceManager.memory().resumeMemoryAllocations(pipeName, creationTime);
    PipeDataNodeResourceManager.memory().resumeMemoryAllocations(pipeName, creationTime, regionId);
    final List<PipeTaskStage> startedStages = new ArrayList<>(3);
    try {
      sinkStage.start();
      startedStages.add(sinkStage);
      processorStage.start();
      startedStages.add(processorStage);
      sourceStage.start();
      startedStages.add(sourceStage);
    } catch (final RuntimeException | Error e) {
      PipeDataNodeResourceManager.memory()
          .cancelPendingMemoryAllocations(pipeName, creationTime, regionId);
      PipeDataNodeResourceManager.memory().cancelPendingMemoryAllocations(pipeName, creationTime);
      for (int i = startedStages.size() - 1; i >= 0; --i) {
        try {
          startedStages.get(i).stop();
        } catch (final RuntimeException | Error stopException) {
          if (stopException != e) {
            e.addSuppressed(stopException);
          }
        }
      }
      throw e;
    }
    LOGGER.info(
        DataNodePipeMessages.START_PIPE_DN_TASK_SUCCESSFULLY_WITHIN_MS,
        this,
        System.currentTimeMillis() - startTime);
  }

  @Override
  public void awaitFirstExecutionUntil(final long deadlineNanos) {
    try {
      sinkStage.awaitFirstExecutionUntil(deadlineNanos);
      processorStage.awaitFirstExecutionUntil(deadlineNanos);
    } catch (final RuntimeException | Error e) {
      PipeDataNodeResourceManager.memory()
          .cancelPendingMemoryAllocations(pipeName, creationTime, regionId);
      PipeDataNodeResourceManager.memory().cancelPendingMemoryAllocations(pipeName, creationTime);
      for (final PipeTaskStage startedStage : List.of(sourceStage, processorStage, sinkStage)) {
        try {
          startedStage.stop();
        } catch (final RuntimeException | Error stopException) {
          if (stopException != e) {
            e.addSuppressed(stopException);
          }
        }
      }
      throw e;
    }
  }

  @Override
  public synchronized void stop() {
    final long startTime = System.currentTimeMillis();
    PipeDataNodeResourceManager.memory()
        .cancelPendingMemoryAllocations(pipeName, creationTime, regionId);
    PipeDataNodeResourceManager.memory().cancelPendingMemoryAllocations(pipeName, creationTime);
    if (!sourceStage.isDropped()) {
      sourceStage.stop();
    }
    if (!processorStage.isDropped()) {
      processorStage.stop();
    }
    if (!sinkStage.isDropped()) {
      sinkStage.stop();
    }
    LOGGER.info(
        DataNodePipeMessages.STOP_PIPE_DN_TASK_SUCCESSFULLY_WITHIN_MS,
        this,
        System.currentTimeMillis() - startTime);
  }

  @Override
  public void registerReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    sinkStage.registerReceiverRuntimeSessions(pipeName, creationTime);
  }

  @Override
  public void discardReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    if (!sinkStage.isDropped()) {
      sinkStage.discardReceiverRuntimeSessions(pipeName, creationTime);
    }
  }

  public int getRegionId() {
    return regionId;
  }

  public String getPipeName() {
    return pipeName;
  }

  public PipeExtractor getPipeExtractor() {
    return ((PipeTaskSourceStage) sourceStage).getPipeExtractor();
  }

  public boolean isCompleted() {
    return isCompleted;
  }

  public void markCompleted() {
    this.isCompleted = true;
  }

  @Override
  public String toString() {
    return pipeName + "@" + regionId;
  }
}
