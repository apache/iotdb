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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.pipe.agent.task.stage;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class PipeTaskProcessorStageTest {

  @Test
  public void testDoNothingProcessorOutputRateLimit() {
    final String processor = BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName();
    Assert.assertEquals(1024, getRateLimit(processor, "1024"), 0);
    Assert.assertEquals(0, getRateLimit(processor, "0"), 0);
    Assert.assertEquals(
        -1,
        PipeTaskProcessorStage.getOutputRateLimitBytesPerSecond(
            processor, new PipeParameters(Map.of())),
        0);
    final PipeException error =
        Assert.assertThrows(PipeException.class, () -> getRateLimit(processor, "1e309"));
    Assert.assertTrue(error.getMessage().contains("Infinity"));
  }

  @Test
  public void testOtherProcessorsIgnoreOutputRateLimit() {
    for (final String processor :
        List.of(
            BuiltinPipePlugin.AGGREGATE_PROCESSOR.getPipePluginName(),
            BuiltinPipePlugin.TUMBLING_TIME_SAMPLING_PROCESSOR.getPipePluginName(),
            "custom-processor")) {
      Assert.assertEquals(-1, getRateLimit(processor, "1"), 0);
      Assert.assertEquals(-1, getRateLimit(processor, "plugin-specific"), 0);
    }
  }

  private static double getRateLimit(final String processor, final String rate) {
    return PipeTaskProcessorStage.getOutputRateLimitBytesPerSecond(
        processor,
        new PipeParameters(
            Map.of(
                PipeProcessorConstant.PROCESSOR_PARSED_EVENT_RATE_LIMIT_BYTES_PER_SECOND_KEY,
                rate)));
  }
}
