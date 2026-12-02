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

package org.apache.iotdb.commons.pipe.agent.plugin;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;

import java.util.Map;

public class PipePluginAgentNormalizationTest {

  @Test
  public void testPreserveTargetDatabaseCase() {
    final PipeParameters normalizedSinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(
                Map.of(
                    "sink",
                    BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName(),
                    "sink.database",
                    "TargetDB")));

    Assert.assertEquals("TargetDB", normalizedSinkParameters.getString("sink.database"));
  }

  @Test
  public void testPreserveConsensusGroupIdCase() {
    final PipeParameters normalizedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(
                Map.of(
                    PipeSourceConstant.EXTRACTOR_KEY,
                    BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
                    PipeSourceConstant.EXTRACTOR_CONSENSUS_GROUP_ID_KEY,
                    "DataRegion[1]")));

    Assert.assertEquals(
        "DataRegion[1]",
        normalizedSourceParameters.getString(PipeSourceConstant.EXTRACTOR_CONSENSUS_GROUP_ID_KEY));
  }

  @Test
  public void testRejectDuplicateKeysAfterNormalization() {
    Assert.assertThrows(
        PipeException.class,
        () ->
            PipePluginAgent.normalizeSourceParameters(
                new PipeParameters(
                    Map.of(
                        "extractor", "iotdb-extractor",
                        "extractor.path", "root.sg.**",
                        " Extractor.Path ", "root.other.**"))));
  }
}
