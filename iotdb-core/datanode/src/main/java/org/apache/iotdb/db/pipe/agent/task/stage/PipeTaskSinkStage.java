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

package org.apache.iotdb.db.pipe.agent.task.stage;

import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.stage.PipeTaskStage;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSinkRuntimeEnvironment;
import org.apache.iotdb.db.pipe.agent.task.execution.PipeSinkSubtaskExecutor;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtaskManager;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import java.util.function.Supplier;

public class PipeTaskSinkStage extends PipeTaskStage {

  protected final String pipeName;
  protected final long creationTime;
  protected final PipeParameters pipeSinkParameters;
  protected final int regionId;
  protected final Supplier<? extends PipeSinkSubtaskExecutor> executor;

  protected String sinkSubtaskId;

  public PipeTaskSinkStage(
      String pipeName,
      long creationTime,
      PipeParameters pipeSinkParameters,
      int regionId,
      Supplier<? extends PipeSinkSubtaskExecutor> executor) {
    this.pipeName = pipeName;
    this.creationTime = creationTime;
    this.pipeSinkParameters = PipePluginAgent.normalizeSinkParameters(pipeSinkParameters);
    this.regionId = regionId;
    this.executor = executor;

    registerSubtask();
  }

  protected void registerSubtask() {
    this.sinkSubtaskId =
        PipeSinkSubtaskManager.instance()
            .register(
                executor,
                pipeSinkParameters,
                new PipeTaskSinkRuntimeEnvironment(pipeName, creationTime, regionId));
  }

  @Override
  public void createSubtask() throws PipeException {
    // Do nothing
  }

  @Override
  public void startSubtask() throws PipeException {
    PipeSinkSubtaskManager.instance().start(pipeName, creationTime, sinkSubtaskId);
  }

  @Override
  public void awaitFirstExecutionUntil(final long deadlineNanos) {
    PipeSinkSubtaskManager.instance()
        .awaitFirstExecutionUntil(pipeName, creationTime, sinkSubtaskId, deadlineNanos);
  }

  @Override
  public void stopSubtask() throws PipeException {
    PipeSinkSubtaskManager.instance().stop(pipeName, creationTime, sinkSubtaskId);
  }

  @Override
  public void registerReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    PipeSinkSubtaskManager.instance()
        .registerReceiverRuntimeSessions(sinkSubtaskId, pipeName, creationTime);
  }

  @Override
  public void discardReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    PipeSinkSubtaskManager.instance()
        .discardReceiverRuntimeSessions(sinkSubtaskId, pipeName, creationTime);
  }

  @Override
  public void dropSubtask() throws PipeException {
    PipeSinkSubtaskManager.instance().deregister(pipeName, creationTime, regionId, sinkSubtaskId);
  }

  public UnboundedBlockingPendingQueue<Event> getPipeSinkPendingQueue() {
    return PipeSinkSubtaskManager.instance()
        .getPipeSinkPendingQueue(pipeName, creationTime, sinkSubtaskId);
  }
}
