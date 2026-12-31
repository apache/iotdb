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

package org.apache.iotdb.commons.pipe.agent.plugin.builtin.processor.donothing;

import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.pipe.api.PipeProcessor;
import org.apache.iotdb.pipe.api.annotation.TableModel;
import org.apache.iotdb.pipe.api.annotation.TreeModel;
import org.apache.iotdb.pipe.api.collector.EventCollector;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeProcessorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;

import org.slf4j.helpers.MessageFormatter;

import java.io.IOException;

@TreeModel
@TableModel
public class DoNothingProcessor implements PipeProcessor {

  @Override
  public void validate(final PipeParameterValidator validator) {
    final PipeParameters parameters = validator.getParameters();
    // SchemaRegion and ConfigRegion also use this class as a fallback for other processors.
    final String processorName = parameters.getString(PipeProcessorConstant.PROCESSOR_KEY);
    if (processorName == null
        || BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName().equals(processorName)) {
      parseOutputRateLimitBytesPerSecond(parameters);
    }
  }

  public static double parseOutputRateLimitBytesPerSecond(final PipeParameters parameters) {
    final double rateLimit;
    try {
      rateLimit =
          parameters.getDoubleOrDefault(
              PipeProcessorConstant.PROCESSOR_PARSED_EVENT_RATE_LIMIT_BYTES_PER_SECOND_KEY,
              PipeProcessorConstant.PROCESSOR_OUTPUT_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT_VALUE);
    } catch (final NumberFormatException e) {
      final PipeParameterNotValidException error =
          invalidRateLimit(
              parameters.getString(
                  PipeProcessorConstant.PROCESSOR_PARSED_EVENT_RATE_LIMIT_BYTES_PER_SECOND_KEY));
      error.initCause(e);
      throw error;
    }
    if (!Double.isFinite(rateLimit)) {
      throw invalidRateLimit(rateLimit);
    }
    return rateLimit;
  }

  private static PipeParameterNotValidException invalidRateLimit(final Object value) {
    return new PipeParameterNotValidException(
        MessageFormatter.format(
                PipeMessages.EXCEPTION_PROCESSOR_OUTPUT_RATE_LIMIT_MUST_BE_FINITE_ARG_C6358EAD,
                value)
            .getMessage());
  }

  @Override
  public void customize(
      PipeParameters parameters, PipeProcessorRuntimeConfiguration configuration) {
    // do nothing
  }

  @Override
  public void process(TabletInsertionEvent tabletInsertionEvent, EventCollector eventCollector)
      throws IOException {
    eventCollector.collect(tabletInsertionEvent);
  }

  @Override
  public void process(TsFileInsertionEvent tsFileInsertionEvent, EventCollector eventCollector)
      throws IOException {
    eventCollector.collect(tsFileInsertionEvent);
  }

  @Override
  public void process(Event event, EventCollector eventCollector) throws IOException {
    eventCollector.collect(event);
  }

  @Override
  public void close() {
    // do nothing
  }
}
