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

import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.task.connection.EventSupplier;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.stage.PipeTaskStage;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskProcessorRuntimeEnvironment;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector;
import org.apache.iotdb.db.pipe.agent.task.execution.PipeProcessorSubtaskExecutor;
import org.apache.iotdb.db.pipe.agent.task.subtask.processor.PipeProcessorSubtask;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.PipeExtractor;
import org.apache.iotdb.pipe.api.PipeProcessor;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeProcessorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.slf4j.helpers.MessageFormatter;

public class PipeTaskProcessorStage extends PipeTaskStage {

  private final PipeProcessorSubtaskExecutor executor;

  private final PipeProcessorSubtask pipeProcessorSubtask;

  /**
   * @param pipeName pipe name
   * @param creationTime pipe creation time
   * @param pipeProcessorParameters used to create {@link PipeProcessor}
   * @param regionId {@link DataRegion} id
   * @param pipeSourceInputEventSupplier used to input {@link Event}s from {@link PipeExtractor}
   * @param pipeSinkOutputPendingQueue used to output {@link Event}s to {@link PipeConnector}
   * @throws PipeException if failed to {@link PipeProcessor#validate(PipeParameterValidator)} or
   *     {@link PipeProcessor#customize(PipeParameters, PipeProcessorRuntimeConfiguration)}}
   */
  public PipeTaskProcessorStage(
      final String pipeName,
      final long creationTime,
      final PipeParameters pipeProcessorParameters,
      final int regionId,
      final long sourceId,
      final EventSupplier pipeSourceInputEventSupplier,
      final UnboundedBlockingPendingQueue<Event> pipeSinkOutputPendingQueue,
      final PipeProcessorSubtaskExecutor executor,
      final PipeTaskMeta pipeTaskMeta,
      final UserEntity sourceUserEntity,
      final String sourcePassword,
      final boolean forceTabletFormat,
      final boolean skipParsing) {
    final PipeProcessorRuntimeConfiguration runtimeConfiguration =
        new PipeTaskRuntimeConfiguration(
            new PipeTaskProcessorRuntimeEnvironment(
                pipeName, creationTime, regionId, pipeTaskMeta, sourceUserEntity, sourcePassword));
    final boolean isDataRegionSource =
        StorageEngine.getInstance().getAllDataRegionIds().contains(new DataRegionId(regionId))
            || PipeRuntimeMeta.isSourceExternal(regionId);
    final PipeParameters normalizedProcessorParameters =
        PipePluginAgent.normalizeProcessorParameters(pipeProcessorParameters);
    final String processorName =
        normalizedProcessorParameters.getStringOrDefault(
            PipeProcessorConstant.PROCESSOR_KEY,
            BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName());
    final double processorOutputRateLimitBytesPerSecond =
        getOutputRateLimitBytesPerSecond(processorName, normalizedProcessorParameters);
    final PipeProcessor pipeProcessor =
        (isDataRegionSource
                ? PipeDataNodeAgent.plugin().dataRegion()
                : PipeDataNodeAgent.plugin().schemaRegion())
            .getConfiguredProcessor(
                processorName, normalizedProcessorParameters, runtimeConfiguration);

    // Should add creation time in taskID, because subtasks are stored in the hashmap
    // PipeProcessorSubtaskWorker.subtasks, and deleted subtasks will be removed by
    // a timed thread. If a pipe is deleted and created again before its subtask is
    // removed, the new subtask will have the same pipeName and regionId as the
    // old one, so we need creationTime to make their hash code different in the map.
    final String taskId = pipeName + "_" + regionId + "_" + creationTime;
    final boolean isUsedForConsensusPipe = pipeName.contains(PipeStaticMeta.CONSENSUS_PIPE_PREFIX);
    final PipeEventCollector pipeSinkOutputEventCollector =
        new PipeEventCollector(
            pipeSinkOutputPendingQueue,
            creationTime,
            regionId,
            sourceId,
            pipeName,
            forceTabletFormat,
            skipParsing,
            processorOutputRateLimitBytesPerSecond,
            isUsedForConsensusPipe);
    this.pipeProcessorSubtask =
        new PipeProcessorSubtask(
            taskId,
            pipeName,
            creationTime,
            regionId,
            pipeSourceInputEventSupplier,
            pipeProcessor,
            pipeSinkOutputEventCollector);

    this.executor = executor;
  }

  static double getOutputRateLimitBytesPerSecond(
      final String processorName, final PipeParameters parameters) {
    // Only the built-in pass-through processor can retry a pending TsFile tablet without
    // replaying a partial output batch or advancing processor state a second time.
    if (!BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName().equals(processorName)) {
      return PipeProcessorConstant.PROCESSOR_OUTPUT_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT_VALUE;
    }

    final double rateLimit =
        parameters.getDoubleOrDefault(
            PipeProcessorConstant.PROCESSOR_PARSED_EVENT_RATE_LIMIT_BYTES_PER_SECOND_KEY,
            PipeProcessorConstant.PROCESSOR_OUTPUT_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT_VALUE);
    if (!Double.isFinite(rateLimit)) {
      throw new PipeException(
          MessageFormatter.format(
                  PipeMessages.EXCEPTION_PROCESSOR_OUTPUT_RATE_LIMIT_MUST_BE_FINITE_ARG_C6358EAD,
                  rateLimit)
              .getMessage());
    }
    return rateLimit;
  }

  @Override
  public void createSubtask() throws PipeException {
    executor.register(pipeProcessorSubtask);
  }

  @Override
  public void startSubtask() throws PipeException {
    pipeProcessorSubtask.prepareForStart();
    try {
      executor.start(pipeProcessorSubtask.getTaskID());
    } catch (final RuntimeException | Error e) {
      stopAfterFailedStart(e);
      throw e;
    }
  }

  @Override
  public void awaitFirstExecutionUntil(final long deadlineNanos) {
    try {
      pipeProcessorSubtask.awaitFirstExecutionUntil(deadlineNanos);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PipeException(e.getMessage(), e);
    }
  }

  private void stopAfterFailedStart(final Throwable failure) {
    try {
      executor.stop(pipeProcessorSubtask.getTaskID());
    } catch (final RuntimeException | Error stopException) {
      if (stopException != failure) {
        failure.addSuppressed(stopException);
      }
    }
  }

  public void wakeUpWorker() {
    pipeProcessorSubtask.wakeUpWorker();
  }

  @Override
  public void stopSubtask() throws PipeException {
    executor.stop(pipeProcessorSubtask.getTaskID());
  }

  @Override
  public void dropSubtask() throws PipeException {
    executor.deregister(pipeProcessorSubtask.getTaskID());
  }
}
