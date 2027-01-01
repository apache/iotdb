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

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.datastructure.visibility.Visibility;
import org.apache.iotdb.commons.pipe.datastructure.visibility.VisibilityUtils;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicTreePatternUtils;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.config.TopicProperty;

import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

public class TopicMetaTest {

  @Test
  public void testMixedCaseAlterReplacesBuiltInKeyAndPreservesExtensionKeys() throws Exception {
    final TopicMeta original =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                " Tag-Filter ",
                " region = \"north\" ",
                "RealTime.Mode",
                " BATCH ",
                "source.CustomOption",
                "CaseSensitive"));
    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(Map.of(" TAG-FILTER ", " region = \"North\" "));
    Assert.assertEquals(3, updated.getConfig().getAttribute().size());
    Assert.assertEquals("region = \"North\"", updated.getConfig().getTagFilter());
    Assert.assertEquals(
        TopicConstant.REALTIME_MODE_BATCH_VALUE, updated.getConfig().getRealtimeMode());
    Assert.assertEquals(
        "CaseSensitive", updated.getConfig().getAttribute().get("source.CustomOption"));
    Assert.assertEquals("region = \"north\"", original.getConfig().getTagFilter());

    Assert.assertEquals(updated, TopicMeta.deserialize(updated.serialize()));
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    updated.serialize(output);
    Assert.assertEquals(
        updated, TopicMeta.deserialize(new ByteArrayInputStream(output.toByteArray())));
  }

  @Test
  public void testPrefixedBackdoorAttributesOverrideGeneratedPipeAttributes() {
    final TopicMeta topic =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATH_KEY,
                "root.generated.**",
                " source.path ",
                "root.backdoor.**",
                TopicConstant.FORMAT_KEY,
                "tablet",
                "sink.format",
                "tsfile"));

    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(topic.generateExtractorAttributes("user")));
    final PipeParameters sinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(topic.generateConnectorAttributes("group")));

    Assert.assertEquals("root.backdoor.**", sourceParameters.getString("source.path"));
    Assert.assertFalse(sourceParameters.getAttribute().containsKey(TopicConstant.PATH_KEY));
    Assert.assertEquals("tsfile", sinkParameters.getString("sink.format"));
    Assert.assertFalse(sinkParameters.getAttribute().containsKey("format"));
  }

  @Test
  public void testAlterReplacesEquivalentPipeAttributeKey() {
    for (final String[] keys :
        new String[][] {
          {"SOURCE.PATH", "source.path"},
          {"extractor.path", "source.path"},
          {"source.path", "extractor.path"}
        }) {
      final TopicMeta original = new TopicMeta("topic", 1L, Map.of(keys[0], "root.old.**"));

      final TopicMeta updated =
          original.deepCopyWithUpdatedAttributes(Map.of(keys[1], "root.new.**"));

      Assert.assertEquals("root.new.**", updated.getConfig().getAttribute().get(keys[1]));
      Assert.assertFalse(updated.getConfig().getAttribute().containsKey(keys[0]));
      Assert.assertNull(
          TopicProperty.getDuplicatePipeAttributeKey(updated.getConfig().getAttribute()));

      final PipeParameters sourceParameters =
          PipePluginAgent.normalizeSourceParameters(
              new PipeParameters(updated.generateExtractorAttributes("user")));
      Assert.assertEquals(
          "root.new.**", sourceParameters.getStringByKeys("extractor.path", "source.path"));
    }
  }

  @Test
  public void testAlteredConnectorAliasIsForwardedToTheSink() {
    final TopicMeta original = new TopicMeta("topic", 1L, Map.of("connector.format", "tablet"));
    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(Map.of("connector.format", "tsfile"));

    final PipeParameters sinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(updated.generateConnectorAttributes("group")));
    Assert.assertEquals(
        "tsfile", sinkParameters.getStringByKeys("connector.format", "sink.format"));
  }

  @Test
  public void testAlterBuiltInKeysReplaceEquivalentPipeAttributeKeys() {
    final TopicMeta original =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATH_KEY,
                "root.old.**",
                "source.path",
                "root.backdoor.**",
                TopicConstant.FORMAT_KEY,
                "tablet",
                "sink.format",
                "tsfile"));

    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(
            Map.of(TopicConstant.PATH_KEY, "root.new.**", TopicConstant.FORMAT_KEY, "tablet"));

    Assert.assertEquals("root.new.**", updated.getConfig().getAttribute().get("path"));
    Assert.assertFalse(updated.getConfig().getAttribute().containsKey("source.path"));
    Assert.assertEquals("tablet", updated.getConfig().getAttribute().get("format"));
    Assert.assertFalse(updated.getConfig().getAttribute().containsKey("sink.format"));

    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(updated.generateExtractorAttributes("subscriber")));
    final PipeParameters sinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(updated.generateConnectorAttributes("group")));
    Assert.assertEquals("root.new.**", sourceParameters.getString("source.path"));
    Assert.assertEquals("tablet", sinkParameters.getString("sink.format"));
  }

  @Test
  public void testGeneratedSinkIdentityCannotBeOverriddenByBackdoorAttributes() {
    final TopicMeta topic =
        new TopicMeta(
            "topic",
            1L,
            Map.of("connector.topic", "other", "connector.consumer-group", "other-group"));

    final PipeParameters sinkParameters =
        PipePluginAgent.normalizeSinkParameters(
            new PipeParameters(topic.generateConnectorAttributes("group")));

    Assert.assertEquals("topic", sinkParameters.getString(PipeSinkConstant.SINK_TOPIC_KEY));
    Assert.assertEquals(
        "group", sinkParameters.getString(PipeSinkConstant.SINK_CONSUMER_GROUP_KEY));
  }

  @Test
  public void testGeneratedPipeSelectorsCannotBeOverriddenByBackdoorAttributes() {
    for (final String selectorKey :
        new String[] {"source.source", "extractor.source", "sink.sink", "connector.sink"}) {
      final TopicMeta topic = new TopicMeta("topic", 1L, Map.of(selectorKey, "overridden-plugin"));

      final Map<String, String> sourceAttributes = topic.generateExtractorAttributes("subscriber");
      final Map<String, String> sinkAttributes = topic.generateConnectorAttributes("group");

      Assert.assertEquals("iotdb-source", sourceAttributes.get("source"));
      Assert.assertEquals("subscription-sink", sinkAttributes.get("sink"));
      if (selectorKey.startsWith("source.") || selectorKey.startsWith("extractor.")) {
        Assert.assertFalse(sourceAttributes.containsKey(selectorKey));
      } else {
        Assert.assertFalse(sinkAttributes.containsKey(selectorKey));
      }
    }
  }

  @Test
  public void testTopicTreePatternParsesPathInclusionAndExclusionWrapper() throws Exception {
    final TopicConfig topicConfig =
        new TopicConfig(
            Map.of(
                TopicConstant.PATH_KEY,
                "INCLUSION(root.db.device1.**,root.db.device2.**), EXCLUSION(root.db.device2.private.**)",
                "source.path.exclusion",
                "root.db.device1.private.**"));

    final TreePattern treePattern = TopicTreePatternUtils.parsePatternFromTopicConfig(topicConfig);

    Assert.assertEquals(
        List.of(new PartialPath("root.db.device1.**"), new PartialPath("root.db.device2.**")),
        treePattern.getBaseInclusionPaths());
    Assert.assertTrue(
        treePattern.matchesMeasurement(new StringArrayDeviceID("root.db.device1"), "sensor"));
    Assert.assertFalse(
        treePattern.matchesMeasurement(
            new StringArrayDeviceID("root.db.device2.private"), "sensor"));
    Assert.assertFalse(
        treePattern.matchesMeasurement(
            new StringArrayDeviceID("root.db.device1.private"), "sensor"));
  }

  @Test
  public void testTopicPathInclusionAndExclusionWrapperGeneratesValidPipeSourceAttributes()
      throws Exception {
    final TopicMeta topicMeta =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATH_KEY,
                "INCLUSION(root.db.device1.**,root.db.device2.**), EXCLUSION(root.db.device2.private.**)",
                "source.path.exclusion",
                "root.db.device1.private.**"));

    final Map<String, String> sourceAttributes = topicMeta.generateExtractorAttributes(null);
    Assert.assertFalse(sourceAttributes.containsKey(TopicConstant.PATH_KEY));
    Assert.assertEquals(
        "root.db.device1.**,root.db.device2.**", sourceAttributes.get("source.path.inclusion"));

    final TreePattern treePattern =
        TreePattern.parsePipePatternFromSourceParameters(
            PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes)));

    Assert.assertEquals(
        List.of(new PartialPath("root.db.device1.**"), new PartialPath("root.db.device2.**")),
        treePattern.getBaseInclusionPaths());
    Assert.assertFalse(
        treePattern.matchesMeasurement(
            new StringArrayDeviceID("root.db.device2.private"), "sensor"));
    Assert.assertFalse(
        treePattern.matchesMeasurement(
            new StringArrayDeviceID("root.db.device1.private"), "sensor"));
  }

  @Test
  public void testTopicPatternInclusionAndExclusionWrapperGeneratesPrefixPipeSourceAttributes()
      throws Exception {
    final TopicMeta topicMeta =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATTERN_KEY,
                "INCLUSION(root.db.device1,root.db.device2), EXCLUSION(root.db.device2.private)"));

    final Map<String, String> sourceAttributes = topicMeta.generateExtractorAttributes(null);
    Assert.assertFalse(sourceAttributes.containsKey(TopicConstant.PATTERN_KEY));
    Assert.assertEquals(
        "root.db.device1,root.db.device2", sourceAttributes.get("source.pattern.inclusion"));
    Assert.assertEquals(
        "root.db.device2.private", sourceAttributes.get("source.pattern.exclusion"));
    Assert.assertEquals("prefix", sourceAttributes.get("source.pattern.format"));

    final TreePattern treePattern =
        TreePattern.parsePipePatternFromSourceParameters(
            PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes)));

    Assert.assertTrue(
        treePattern.matchesMeasurement(new StringArrayDeviceID("root.db.device1"), "sensor"));
    Assert.assertTrue(
        treePattern.matchesMeasurement(new StringArrayDeviceID("root.db.device2"), "sensor"));
    Assert.assertFalse(
        treePattern.matchesMeasurement(
            new StringArrayDeviceID("root.db.device2.private"), "sensor"));
  }

  @Test
  public void testTopicTreePatternUsesEffectiveSourcePathOverride() throws Exception {
    final TopicConfig topicConfig =
        new TopicConfig(
            Map.of(
                TopicConstant.PATH_KEY,
                "INCLUSION(root.__audit.**), EXCLUSION(root.__audit.tmp.**)",
                "source.path",
                "root.user.**"));

    final TreePattern treePattern = TopicTreePatternUtils.parsePatternFromTopicConfig(topicConfig);

    Assert.assertEquals(
        List.of(new PartialPath("root.user.**")), treePattern.getBaseInclusionPaths());
  }

  @Test
  public void testTopicPatternMatchesEachMeasurementOnItsOwnDevice() {
    final TreePattern pattern =
        TopicTreePatternUtils.parsePatternFromTopicConfig(
            new TopicConfig(Map.of(TopicConstant.PATTERN_KEY, "root.db.d1.s1,root.db.d2.s2")));
    final StringArrayDeviceID d1 = new StringArrayDeviceID("root.db.d1");
    final StringArrayDeviceID d2 = new StringArrayDeviceID("root.db.d2");

    Assert.assertTrue(pattern.matchesMeasurement(d1, "s1"));
    Assert.assertTrue(pattern.matchesMeasurement(d1, "s11"));
    Assert.assertFalse(pattern.matchesMeasurement(d1, "s2"));
    Assert.assertTrue(pattern.matchesMeasurement(d2, "s2"));
    Assert.assertFalse(pattern.matchesMeasurement(d2, "s1"));
  }

  @Test
  public void testTopicDevicePrefixDoesNotMatchOtherDevices() {
    final TreePattern pattern =
        TopicTreePatternUtils.parsePatternFromTopicConfig(
            new TopicConfig(Map.of(TopicConstant.PATTERN_KEY, "root.db.d1.s1,root.db.d2")));

    Assert.assertFalse(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d1"), "s2"));
    Assert.assertTrue(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d2"), "s2"));
  }

  @Test
  public void testTopicExclusionPreservesSameMeasurementOnOtherDevices() {
    final TopicConfig topicConfig =
        new TopicConfig(
            Map.of(
                TopicConstant.PATTERN_KEY,
                "INCLUSION(root.db.d1.s1, root.db.d2.s1), EXCLUSION(root.db.d2.s1)"));
    final TreePattern pattern = TopicTreePatternUtils.parsePatternFromTopicConfig(topicConfig);

    Assert.assertTrue(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d1"), "s1"));
    Assert.assertFalse(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d2"), "s1"));
  }

  @Test
  public void testTopicPatternAndPathExclusionsMatchInConsensusAndPipe() {
    final TopicMeta topic =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATTERN_KEY,
                "INCLUSION(root.db), EXCLUSION(root.db.d2)",
                "source.pattern.exclusion",
                "root.db.d3",
                "source.path.exclusion",
                "root.db.d4.s1"));
    final TreePattern consensusPattern =
        TopicTreePatternUtils.parsePatternFromTopicConfig(topic.getConfig());
    final TreePattern pipePattern =
        TreePattern.parsePipePatternFromSourceParameters(
            new PipeParameters(topic.generateExtractorAttributes("subscriber")));

    for (final TreePattern pattern : List.of(consensusPattern, pipePattern)) {
      Assert.assertTrue(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d1"), "s1"));
      Assert.assertFalse(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d2"), "s1"));
      Assert.assertFalse(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d3"), "s1"));
      Assert.assertFalse(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d4"), "s1"));
      Assert.assertTrue(pattern.matchesMeasurement(new StringArrayDeviceID("root.db.d4"), "s11"));
    }
  }

  @Test
  public void testTopicTreePatternKeepsPrefixSemanticsForPatternWrapper() throws Exception {
    final TopicConfig topicConfig =
        new TopicConfig(
            Map.of(
                TopicConstant.PATTERN_KEY,
                "INCLUSION(root.db.device1,root.db.device2), EXCLUSION(root.db.device2.private)",
                "source.path.exclusion",
                "root.db.device1.private.**"));

    final TreePattern treePattern = TopicTreePatternUtils.parsePatternFromTopicConfig(topicConfig);

    Assert.assertEquals(8, treePattern.getBaseInclusionPaths().size());
    Assert.assertTrue(
        treePattern.mayOverlapWithDevice(new StringArrayDeviceID("root.db.device1.child")));
    Assert.assertFalse(
        treePattern.mayOverlapWithDevice(new StringArrayDeviceID("root.db.device2.private.child")));
    Assert.assertFalse(
        treePattern.mayOverlapWithDevice(new StringArrayDeviceID("root.db.device1.private.child")));
  }

  @Test
  public void testSourceDatabaseNameAliasesOverrideAndAlterGeneratedAttributes() {
    final TopicMeta original =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                SystemConstant.SQL_DIALECT_KEY,
                SystemConstant.SQL_DIALECT_TABLE_VALUE,
                "extractor.database-name",
                "override_db",
                "source.table-name",
                "override_table"));

    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(original.generateExtractorAttributes("user")));
    Assert.assertEquals("override_db", sourceParameters.getString("source.database"));
    Assert.assertEquals("override_table", sourceParameters.getString("source.table"));

    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(
            Map.of(
                TopicConstant.DATABASE_KEY,
                "updated_db",
                TopicConstant.TABLE_KEY,
                "updated_table"));
    Assert.assertFalse(updated.getConfig().getAttribute().containsKey("extractor.database-name"));
    Assert.assertFalse(updated.getConfig().getAttribute().containsKey("source.table-name"));

    final PipeParameters updatedSourceParameters =
        PipePluginAgent.normalizeSourceParameters(
            new PipeParameters(updated.generateExtractorAttributes("user")));
    Assert.assertEquals("updated_db", updatedSourceParameters.getString("source.database"));
    Assert.assertEquals("updated_table", updatedSourceParameters.getString("source.table"));
  }

  @Test
  public void testAlterLooseRangeRemovesHistoryAndRealtimeAliases() {
    final TopicMeta original =
        new TopicMeta(
            "topic",
            1L,
            Map.of("source.history.loose-range", "all", "extractor.realtime.loose-range", "all"));

    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(Map.of(TopicConstant.LOOSE_RANGE_KEY, "false"));

    Assert.assertFalse(
        updated.getConfig().getAttribute().containsKey("source.history.loose-range"));
    Assert.assertFalse(
        updated.getConfig().getAttribute().containsKey("extractor.realtime.loose-range"));
    Assert.assertEquals(
        "false",
        PipePluginAgent.normalizeSourceParameters(
                new PipeParameters(updated.generateExtractorAttributes("user")))
            .getString("source.history.loose-range"));
  }

  @Test
  public void testAlterBuiltInKeysPreservesOtherPipeStages() {
    final TopicMeta original =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                " EXTRACTOR.PATH ", "root.old.**",
                "processor.path", "transform",
                "sink.path", "destination",
                "source.mode", "live",
                "processor.mode", "ON",
                "connector.format", "tsfile",
                "source.format", "input",
                "processor.format", "custom",
                "source.retention.ms", "100"));

    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(
            Map.of(
                " PATH ",
                "root.new.**",
                "mode",
                "snapshot",
                "format",
                "tablet",
                "retention.ms",
                "200"));

    Assert.assertEquals(
        Map.of("processor.path", "transform", "processor.mode", "ON", "processor.format", "custom"),
        updated.generateProcessorAttributes());
    final Map<String, String> attributes = updated.getConfig().getAttribute();
    Assert.assertEquals("destination", attributes.get("sink.path"));
    Assert.assertEquals("input", attributes.get("source.format"));
    Assert.assertEquals("100", attributes.get("source.retention.ms"));
    Assert.assertFalse(attributes.containsKey(" EXTRACTOR.PATH "));
    Assert.assertFalse(attributes.containsKey("source.mode"));
    Assert.assertFalse(attributes.containsKey("connector.format"));
  }

  @Test
  public void testAlterPreservesDuplicatePipeAttributesForValidation() {
    final TopicMeta original = new TopicMeta("topic", 1L, Map.of("source.path", "root.old.**"));

    final TopicMeta updated =
        original.deepCopyWithUpdatedAttributes(
            Map.of("source.path", "root.first.**", "extractor.path", "root.second.**"));

    Assert.assertEquals(
        "source.path",
        TopicProperty.getDuplicatePipeAttributeKey(updated.getConfig().getAttribute()));
  }

  @Test
  public void testSourceBackdoorCannotOverrideSubscriptionCredentials() {
    final TopicMeta topic =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                "source.username", "root",
                "SOURCE.USER", "root",
                "source.password", "root-password",
                "source.user-id", "0"));

    final Map<String, String> attributesWithoutPassword =
        topic.generateExtractorAttributes("subscriber", null);
    Assert.assertEquals("subscriber", attributesWithoutPassword.get("username"));
    Assert.assertFalse(attributesWithoutPassword.containsKey("source.user"));
    Assert.assertFalse(attributesWithoutPassword.containsKey("source.username"));
    Assert.assertFalse(attributesWithoutPassword.containsKey("source.password"));
    Assert.assertFalse(attributesWithoutPassword.containsKey("source.user-id"));

    final Map<String, String> attributesWithPassword =
        topic.generateExtractorAttributes("subscriber", "subscriber-password");
    Assert.assertEquals("subscriber", attributesWithPassword.get("username"));
    Assert.assertEquals("subscriber-password", attributesWithPassword.get("password"));
  }

  @Test
  public void testSourceBackdoorCannotOverrideSubscriptionSqlDialect() {
    final TopicMeta topic =
        new TopicMeta(
            "topic",
            1L,
            Map.of(SystemConstant.SQL_DIALECT_KEY, "table", "source.__system.sql-dialect", "tree"));

    final Map<String, String> attributes = topic.generateExtractorAttributes("subscriber", null);
    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(attributes));

    Assert.assertEquals("table", attributes.get(SystemConstant.SQL_DIALECT_KEY));
    Assert.assertFalse(attributes.containsKey("source.__system.sql-dialect"));
    Assert.assertEquals(
        Visibility.TABLE_ONLY, VisibilityUtils.calculateFromExtractorParameters(sourceParameters));
  }

  @Test
  public void testSourceBackdoorCannotOverrideSubscriptionPrivilegeFiltering() {
    for (final String key : new String[] {"source.skipif", "SOURCE.SKIPIF"}) {
      final TopicMeta topic = new TopicMeta("topic", 1L, Map.of(key, ""));
      final Map<String, String> attributes = topic.generateExtractorAttributes("subscriber", null);

      Assert.assertEquals("no-privileges", attributes.get("skipif"));
      Assert.assertFalse(attributes.containsKey(key));
    }
  }

  @Test
  public void testLegacyDuplicateAttributesAreIndependentOfSerializedOrder() throws Exception {
    for (final boolean reversed : new boolean[] {false, true}) {
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      final DataOutputStream out = new DataOutputStream(bytes);
      ReadWriteIOUtils.write("topic", out);
      ReadWriteIOUtils.write(1L, out);
      final String[][] attributes = {
        {"path", " root.Canonical.** "},
        {" PATH ", "root.ignored.**"},
        {" TAG-FILTER ", " region = 'North' "},
        {"Tag-Filter", "region = 'South'"},
        {"custom.Option", " Mixed Case "}
      };
      ReadWriteIOUtils.write(attributes.length, out);
      for (int i = 0; i < attributes.length; i++) {
        final String[] entry = attributes[reversed ? attributes.length - 1 - i : i];
        ReadWriteIOUtils.write(entry[0], out);
        ReadWriteIOUtils.write(entry[1], out);
      }
      ReadWriteIOUtils.write(1, out);
      ReadWriteIOUtils.write("group", out);

      final byte[] serialized = bytes.toByteArray();
      for (final TopicMeta restored :
          new TopicMeta[] {
            TopicMeta.deserialize(ByteBuffer.wrap(serialized)),
            TopicMeta.deserialize(new ByteArrayInputStream(serialized))
          }) {
        Assert.assertEquals(
            Map.of(
                TopicConstant.PATH_KEY,
                "root.Canonical.**",
                TopicConstant.TAG_FILTER_KEY,
                "region = 'North'",
                "custom.Option",
                " Mixed Case "),
            restored.getConfig().getAttribute());
        Assert.assertTrue(restored.isSubscribedByConsumerGroup("group"));
      }
    }
  }

  @Test
  public void testEffectivePipePrefixesWinOnLegacyDeserialization() throws Exception {
    for (final boolean reversed : new boolean[] {false, true}) {
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      final DataOutputStream out = new DataOutputStream(bytes);
      ReadWriteIOUtils.write("topic", out);
      ReadWriteIOUtils.write(1L, out);
      final String[][] attributes = {
        {"extractor.path", "root.inert.**"},
        {"Source.Path", "root.effective.**"},
        {"connector.format", "tsfile"},
        {"Sink.Format", "tablet"}
      };
      ReadWriteIOUtils.write(attributes.length, out);
      for (int i = 0; i < attributes.length; i++) {
        final String[] entry = attributes[reversed ? attributes.length - 1 - i : i];
        ReadWriteIOUtils.write(entry[0], out);
        ReadWriteIOUtils.write(entry[1], out);
      }
      ReadWriteIOUtils.write(0, out);

      final byte[] serialized = bytes.toByteArray();
      for (final TopicMeta restored :
          new TopicMeta[] {
            TopicMeta.deserialize(ByteBuffer.wrap(serialized)),
            TopicMeta.deserialize(new ByteArrayInputStream(serialized))
          }) {
        final Map<String, String> restoredAttributes = restored.getConfig().getAttribute();
        Assert.assertEquals("root.effective.**", restoredAttributes.get("Source.Path"));
        Assert.assertFalse(restoredAttributes.containsKey("extractor.path"));
        Assert.assertEquals("tablet", restoredAttributes.get("Sink.Format"));
        Assert.assertFalse(restoredAttributes.containsKey("connector.format"));
      }
    }
  }

  @Test
  public void testDeserializationCanonicalizesLegacyMixedCaseAttributes() throws Exception {
    final TopicMeta topic = new TopicMeta("topic", 1L, Map.of());
    // Simulate metadata written before key canonicalization was introduced.
    topic.getConfig().getAttribute().put("Tag-Filter", "region = \"North\"");
    final TopicMeta fromBuffer = TopicMeta.deserialize(topic.serialize());
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    topic.serialize(output);
    final TopicMeta fromStream =
        TopicMeta.deserialize(new ByteArrayInputStream(output.toByteArray()));
    for (final TopicMeta restored : new TopicMeta[] {fromBuffer, fromStream}) {
      Assert.assertEquals(
          Map.of(TopicConstant.TAG_FILTER_KEY, "region = \"North\""),
          restored.getConfig().getAttribute());
    }
  }
}
