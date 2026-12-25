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

package org.apache.iotdb.commons.subscription.topic;

import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

public class TopicMetaTest {

  @Test
  public void testNormalizeBuiltinAttributesAndPreserveExtensionAttributes() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(" PATH ", " Root.SG.** ");
    attributes.put(" Extension.Option ", " Mixed Value ");

    final TopicMeta topicMeta = new TopicMeta("topic", 1L, attributes);

    Assert.assertEquals(
        "Root.SG.**", topicMeta.getConfig().getAttribute().get(TopicConstant.PATH_KEY));
    Assert.assertEquals(
        " Mixed Value ", topicMeta.getConfig().getAttribute().get(" Extension.Option "));
  }

  @Test
  public void testNormalizeAttributesAfterLegacyDeserialization() throws IOException {
    final byte[] serialized = serializeLegacyTopicMeta();
    final TopicMeta fromInputStream = TopicMeta.deserialize(new ByteArrayInputStream(serialized));
    final TopicMeta fromByteBuffer = TopicMeta.deserialize(ByteBuffer.wrap(serialized));

    Assert.assertEquals(
        "Root.SG.**", fromInputStream.getConfig().getAttribute().get(TopicConstant.PATH_KEY));
    Assert.assertEquals(
        "Root.SG.**", fromByteBuffer.getConfig().getAttribute().get(TopicConstant.PATH_KEY));
  }

  @Test
  public void testBackdoorAttributesOverrideGeneratedPipeAttributes() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.PATH_KEY, "root.generated.**");
    attributes.put("source.path", "root.backdoor.**");
    attributes.put(TopicConstant.FORMAT_KEY, TopicConstant.FORMAT_TS_FILE_VALUE);
    attributes.put("sink.format", "custom-format");
    final TopicMeta topicMeta = new TopicMeta("topic", 1L, attributes);

    final Map<String, String> extractorAttributes = topicMeta.generateExtractorAttributes();
    Assert.assertFalse(extractorAttributes.containsKey(TopicConstant.PATH_KEY));
    Assert.assertEquals("root.backdoor.**", extractorAttributes.get("source.path"));
    Assert.assertEquals(
        "root.backdoor.**",
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(extractorAttributes))
            .getString("source.path"));

    final Map<String, String> connectorAttributes = topicMeta.generateConnectorAttributes("group");
    Assert.assertFalse(connectorAttributes.containsKey("format"));
    Assert.assertEquals("custom-format", connectorAttributes.get("sink.format"));
    Assert.assertEquals(
        "custom-format",
        PipePluginAgent.normalizeSinkParameters(new PipeParameters(connectorAttributes))
            .getString("sink.format"));
  }

  @Test
  public void testCanonicalAttributeWinsOnLegacyDeserialization() throws IOException {
    final byte[] canonicalAttributeLast =
        serializeLegacyTopicMeta(" PATH ", "root.alias.**", "path", "root.canonical.**");
    final byte[] canonicalAttributeFirst =
        serializeLegacyTopicMeta("path", "root.canonical.**", " PATH ", "root.alias.**");

    for (final byte[] serialized : new byte[][] {canonicalAttributeLast, canonicalAttributeFirst}) {
      final TopicMeta fromInputStream = TopicMeta.deserialize(new ByteArrayInputStream(serialized));
      final TopicMeta fromByteBuffer = TopicMeta.deserialize(ByteBuffer.wrap(serialized));

      Assert.assertEquals(
          "root.canonical.**",
          fromInputStream.getConfig().getAttribute().get(TopicConstant.PATH_KEY));
      Assert.assertEquals(
          "root.canonical.**",
          fromByteBuffer.getConfig().getAttribute().get(TopicConstant.PATH_KEY));
    }
  }

  @Test
  public void testDuplicatePipeAttributeAliasesAreDeduplicatedOnLegacyDeserialization()
      throws IOException {
    final byte[][] serializedTopics = {
      serializeLegacyTopicMeta(
          "extractor.path",
          "root.extractor.**",
          "source.path",
          "root.canonical.**",
          " Source.Path ",
          "root.padded.**",
          "SOURCE.Path",
          "root.uppercase.**",
          "processor",
          "custom-processor",
          " PROCESSOR ",
          "other-processor"),
      serializeLegacyTopicMeta(
          " Source.Path ",
          "root.padded.**",
          "SOURCE.Path",
          "root.uppercase.**",
          "source.path",
          "root.canonical.**",
          "extractor.path",
          "root.extractor.**",
          " PROCESSOR ",
          "other-processor",
          "processor",
          "custom-processor")
    };

    for (final byte[] serialized : serializedTopics) {
      final TopicMeta fromInputStream = TopicMeta.deserialize(new ByteArrayInputStream(serialized));
      final TopicMeta fromByteBuffer = TopicMeta.deserialize(ByteBuffer.wrap(serialized));

      for (final TopicMeta topicMeta : new TopicMeta[] {fromInputStream, fromByteBuffer}) {
        Assert.assertEquals(
            "root.canonical.**",
            PipePluginAgent.normalizeSourceParameters(
                    new PipeParameters(topicMeta.generateExtractorAttributes()))
                .getString("source.path"));
        Assert.assertEquals(
            "custom-processor",
            PipePluginAgent.normalizeProcessorParameters(
                    new PipeParameters(topicMeta.generateProcessorAttributes()))
                .getString("processor"));
      }
    }
  }

  @Test
  public void testEffectivePipePrefixesWinOnLegacyDeserialization() throws IOException {
    final byte[][] serializedTopics = {
      serializeLegacyTopicMeta(
          "extractor.path",
          "root.inert.**",
          "Source.Path",
          "root.effective.**",
          "connector.format",
          "tsfile",
          "Sink.Format",
          "tablet"),
      serializeLegacyTopicMeta(
          "Sink.Format",
          "tablet",
          "connector.format",
          "tsfile",
          "Source.Path",
          "root.effective.**",
          "extractor.path",
          "root.inert.**")
    };

    for (final byte[] serialized : serializedTopics) {
      final TopicMeta fromInputStream = TopicMeta.deserialize(new ByteArrayInputStream(serialized));
      final TopicMeta fromByteBuffer = TopicMeta.deserialize(ByteBuffer.wrap(serialized));

      for (final TopicMeta topicMeta : new TopicMeta[] {fromInputStream, fromByteBuffer}) {
        final Map<String, String> attributes = topicMeta.getConfig().getAttribute();
        Assert.assertEquals("root.effective.**", attributes.get("Source.Path"));
        Assert.assertFalse(attributes.containsKey("extractor.path"));
        Assert.assertEquals("tablet", attributes.get("Sink.Format"));
        Assert.assertFalse(attributes.containsKey("connector.format"));
      }
    }
  }

  private byte[] serializeLegacyTopicMeta() throws IOException {
    return serializeLegacyTopicMeta(" PATH ", " Root.SG.** ");
  }

  private byte[] serializeLegacyTopicMeta(final String... keyValuePairs) throws IOException {
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    final DataOutputStream dataOutput = new DataOutputStream(output);
    ReadWriteIOUtils.write("topic", dataOutput);
    ReadWriteIOUtils.write(1L, dataOutput);
    ReadWriteIOUtils.write(keyValuePairs.length / 2, dataOutput);
    for (int i = 0; i < keyValuePairs.length; i += 2) {
      ReadWriteIOUtils.write(keyValuePairs[i], dataOutput);
      ReadWriteIOUtils.write(keyValuePairs[i + 1], dataOutput);
    }
    ReadWriteIOUtils.write(0, dataOutput);
    return output.toByteArray();
  }
}
