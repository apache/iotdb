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

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.task.connection.EventSupplier;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.stage.PipeTaskStage;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSourceRuntimeEnvironment;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.pipe.api.PipeExtractor;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicReference;

public class PipeTaskSourceStage extends PipeTaskStage {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTaskSourceStage.class);

  private final PipeExtractor pipeExtractor;
  private volatile boolean isStarted;
  private boolean isClosed;
  private final AtomicReference<Throwable> startFailure = new AtomicReference<>();
  private final AtomicReference<Runnable> sourceStartedCallback = new AtomicReference<>();

  PipeTaskSourceStage(final PipeExtractor pipeExtractor) {
    this.pipeExtractor = pipeExtractor;
  }

  public PipeTaskSourceStage(
      String pipeName,
      long creationTime,
      PipeParameters sourceParameters,
      int regionId,
      PipeTaskMeta pipeTaskMeta) {
    final boolean isDataRegionSource =
        StorageEngine.getInstance().getAllDataRegionIds().contains(new DataRegionId(regionId))
            || PipeRuntimeMeta.isSourceExternal(regionId);
    final PipeParameters normalizedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(sourceParameters);
    pipeExtractor =
        isDataRegionSource
            ? PipeDataNodeAgent.plugin().dataRegion().reflectSource(normalizedSourceParameters)
            : PipeDataNodeAgent.plugin().schemaRegion().reflectSource(normalizedSourceParameters);

    // Validate and customize should be called before createSubtask. this allows source exposing
    // exceptions in advance.
    try {
      // 1. Validate source parameters
      pipeExtractor.validate(new PipeParameterValidator(normalizedSourceParameters));

      // 2. Customize source
      final PipeTaskRuntimeConfiguration runtimeConfiguration =
          new PipeTaskRuntimeConfiguration(
              new PipeTaskSourceRuntimeEnvironment(pipeName, creationTime, regionId, pipeTaskMeta));
      pipeExtractor.customize(normalizedSourceParameters, runtimeConfiguration);
    } catch (Exception | Error e) {
      try {
        pipeExtractor.close();
      } catch (Exception | Error closeException) {
        if (closeException != e) {
          e.addSuppressed(closeException);
        }
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_SOURCE_AFTER_FAILED_TO, closeException);
      }
      if (e instanceof Error) {
        throw (Error) e;
      }
      throw new PipeException(e.getMessage(), e);
    }
  }

  @Override
  public void createSubtask() throws PipeException {
    // Do nothing
  }

  @Override
  public void startSubtask() throws PipeException {
    final Throwable previousStartFailure = startFailure.get();
    if (previousStartFailure != null) {
      if (previousStartFailure instanceof Error error) {
        throw error;
      }
      throw (PipeException) previousStartFailure;
    }
    try {
      pipeExtractor.start();
      isStarted = true;
      final Runnable callback = sourceStartedCallback.get();
      if (callback != null) {
        callback.run();
      }
    } catch (Exception | Error e) {
      isStarted = false;
      try {
        closeExtractor();
      } catch (Exception | Error closeException) {
        if (closeException != e) {
          e.addSuppressed(closeException);
        }
      }
      if (e instanceof Error error) {
        startFailure.set(error);
        throw error;
      }
      final PipeException pipeException = new PipeException(e.getMessage(), e);
      startFailure.set(pipeException);
      throw pipeException;
    }
  }

  @Override
  public void stopSubtask() throws PipeException {
    isStarted = false;
  }

  @Override
  public void dropSubtask() throws PipeException {
    try {
      closeExtractor();
    } catch (Exception e) {
      throw new PipeException(e.getMessage(), e);
    }
  }

  private synchronized void closeExtractor() throws Exception {
    isStarted = false;
    if (!isClosed) {
      pipeExtractor.close();
      isClosed = true;
    }
  }

  public void setSourceStartedCallback(final Runnable sourceStartedCallback) {
    this.sourceStartedCallback.set(sourceStartedCallback);
  }

  public EventSupplier getEventSupplier() {
    return () -> isStarted ? pipeExtractor.supply() : null;
  }

  public PipeExtractor getPipeExtractor() {
    return pipeExtractor;
  }

  public long getSourceId() {
    if (!(pipeExtractor instanceof IoTDBDataRegionSource)) {
      return Long.MIN_VALUE;
    }
    // Full-FLUSH barriers are delivered by the realtime source. Use that same instance ID for
    // collector failure reports so a report from a replaced source cannot invalidate its successor.
    // Historical extraction is checked separately and must be exhausted before completion.
    final PipeRealtimeDataRegionSource realtimeSource =
        ((IoTDBDataRegionSource) pipeExtractor).getRealtimeSourceForCompletion();
    return realtimeSource == null ? Long.MIN_VALUE : realtimeSource.getSourceId();
  }
}
