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
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.junit.Assert;
import org.junit.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class PipePluginAgentNormalizationTest {

  @Test
  public void testNormalizeSinkParametersWithBlankConnectorName() {
    final PipeParameters normalizedSinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(
                Map.of(
                    PipeSinkConstant.CONNECTOR_KEY,
                    " ",
                    " Connector.Node-URLs ",
                    "127.0.0.1:6667")));

    Assert.assertEquals(
        "127.0.0.1:6667",
        normalizedSinkParameters.getString(PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY));
  }

  @Test
  public void testBlankSourceAndProcessorSelectorsUseDefaults() {
    final PipeParameters normalizedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(Map.of(PipeSourceConstant.SOURCE_KEY, " ")));
    Assert.assertEquals(
        BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
        normalizedSourceParameters.getStringOrDefault(
            List.of(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
            BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName()));

    final PipeParameters normalizedProcessorParameters =
        PipePluginAgent.normalizeProcessorParameters(
            new PipeParameters(Map.of(PipeProcessorConstant.PROCESSOR_KEY, " ")));
    Assert.assertEquals(
        BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName(),
        normalizedProcessorParameters.getStringOrDefault(
            PipeProcessorConstant.PROCESSOR_KEY,
            BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName()));
  }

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
  public void testPreserveTimestampParameterValueCase() {
    final String timestamp = "2024-01-01T00:00:00Z";
    final PipeParameters normalizedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(
                Map.of(
                    PipeSourceConstant.EXTRACTOR_KEY,
                    BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
                    PipeSourceConstant.EXTRACTOR_START_TIME_KEY,
                    timestamp,
                    PipeSourceConstant.SOURCE_END_TIME_KEY,
                    timestamp,
                    PipeSourceConstant.EXTRACTOR_HISTORY_START_TIME_KEY,
                    timestamp,
                    PipeSourceConstant.SOURCE_HISTORY_END_TIME_KEY,
                    timestamp)));
    final PipeParameters normalizedProcessorParameters =
        PipePluginAgent.normalizeProcessorParameters(
            new PipeParameters(
                Map.of(
                    PipeProcessorConstant.PROCESSOR_KEY,
                    BuiltinPipePlugin.DO_NOTHING_PROCESSOR.getPipePluginName(),
                    PipeProcessorConstant.PROCESSOR_SLIDING_BOUNDARY_TIME_KEY,
                    timestamp)));

    Assert.assertEquals(
        timestamp,
        normalizedSourceParameters.getString(PipeSourceConstant.EXTRACTOR_START_TIME_KEY));
    Assert.assertEquals(
        timestamp, normalizedSourceParameters.getString(PipeSourceConstant.SOURCE_END_TIME_KEY));
    Assert.assertEquals(
        timestamp,
        normalizedSourceParameters.getString(PipeSourceConstant.EXTRACTOR_HISTORY_START_TIME_KEY));
    Assert.assertEquals(
        timestamp,
        normalizedSourceParameters.getString(PipeSourceConstant.SOURCE_HISTORY_END_TIME_KEY));
    Assert.assertEquals(
        timestamp,
        normalizedProcessorParameters.getString(
            PipeProcessorConstant.PROCESSOR_SLIDING_BOUNDARY_TIME_KEY));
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

  @Test
  public void testRejectEquivalentBuiltinKeysOnCreateAndUpdate() {
    Assert.assertThrows(
        PipeException.class,
        () ->
            PipePluginAgent.normalizeSourceParameters(
                new PipeParameters(Map.of("source.path", "root.a.**", "path", "root.b.**"))));
    Assert.assertThrows(
        PipeException.class,
        () ->
            PipePluginAgent.normalizeSinkParametersForUpdate(
                new PipeParameters(
                    Map.of("sink.database", "TargetDB", " Connector.Database ", "OtherDB")),
                new PipeParameters(
                    Map.of("sink", BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName()))));
  }

  @Test
  public void testLegacyAliasSelectionIsIndependentOfOrder() {
    final Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put(" Connector.Database ", "IgnoredDB");
    attributes.put("sink.database", "TargetDB");
    attributes.put(" NODE-URLS ", "FirstHost");
    attributes.put(" Sink.Node-Urls ", "OtherHost");
    final Map<String, String> reversed = new LinkedHashMap<>();
    reversed.put(" Sink.Node-Urls ", "OtherHost");
    reversed.put(" NODE-URLS ", "FirstHost");
    reversed.put("sink.database", "TargetDB");
    reversed.put(" Connector.Database ", "IgnoredDB");

    for (final Map<String, String> input : List.of(attributes, reversed)) {
      Assert.assertEquals(
          Map.of("sink.database", "TargetDB", "node-urls", "FirstHost"),
          PipePluginAgent.normalizeSinkParametersForDeserialization(new PipeParameters(input))
              .getAttribute());
    }
  }

  @Test
  public void testCustomPluginAliasesRemainDistinct() {
    final Map<String, String> attributes =
        Map.of("processor", "custom-processor", "processor.mode", " ON ", "mode", "Off");
    Assert.assertEquals(
        attributes,
        PipePluginAgent.normalizeProcessorParameters(new PipeParameters(attributes))
            .getAttribute());
    Assert.assertEquals(
        attributes,
        PipePluginAgent.normalizeProcessorParametersForDeserialization(
                new PipeParameters(attributes))
            .getAttribute());
  }

  @Test
  public void testDeserializationPrefersCanonicalKeyOverPaddedDuplicate() {
    final Map<String, String> paddedKeyFirst = new LinkedHashMap<>();
    paddedKeyFirst.put(PipeSourceConstant.EXTRACTOR_KEY, "iotdb-extractor");
    paddedKeyFirst.put(" Extractor.Path ", "root.other.**");
    paddedKeyFirst.put("extractor.path", "root.sg.**");

    final Map<String, String> canonicalKeyFirst = new LinkedHashMap<>();
    canonicalKeyFirst.put(PipeSourceConstant.EXTRACTOR_KEY, "iotdb-extractor");
    canonicalKeyFirst.put("extractor.path", "root.sg.**");
    canonicalKeyFirst.put(" Extractor.Path ", "root.other.**");

    Assert.assertEquals(
        "root.sg.**",
        PipePluginAgent.normalizeSourceParametersForDeserialization(
                new PipeParameters(paddedKeyFirst))
            .getString(PipeSourceConstant.EXTRACTOR_PATH_KEY));
    Assert.assertEquals(
        "root.sg.**",
        PipePluginAgent.normalizeSourceParametersForDeserialization(
                new PipeParameters(canonicalKeyFirst))
            .getString(PipeSourceConstant.EXTRACTOR_PATH_KEY));
  }
}
