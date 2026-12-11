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

package org.apache.iotdb.commons.conf;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.PipeParameterDefinitions;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.subscription.meta.topic.TopicParameterDefinitions;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.Properties;

import static org.apache.iotdb.commons.conf.ConfigValidation.BOOLEAN;
import static org.apache.iotdb.commons.conf.ConfigValidation.DOUBLE;
import static org.apache.iotdb.commons.conf.ConfigValidation.INT;
import static org.apache.iotdb.commons.conf.ConfigValidation.LONG;
import static org.apache.iotdb.commons.conf.ConfigValidation.STRING;
import static org.apache.iotdb.commons.conf.ConfigValidation.database;
import static org.apache.iotdb.commons.conf.ConfigValidation.databaseAlias;
import static org.apache.iotdb.commons.conf.ConfigValidation.directories;
import static org.apache.iotdb.commons.conf.ConfigValidation.directory;
import static org.apache.iotdb.commons.conf.ConfigValidation.nonNegative;
import static org.apache.iotdb.commons.conf.ConfigValidation.oneOf;
import static org.apache.iotdb.commons.conf.ConfigValidation.percentage;
import static org.apache.iotdb.commons.conf.ConfigValidation.positive;
import static org.apache.iotdb.commons.conf.ConfigValidation.range;
import static org.apache.iotdb.commons.conf.ConfigValidation.startupCritical;
import static org.apache.iotdb.commons.conf.ConfigValidation.unrestricted;
import static org.apache.iotdb.commons.conf.ConfigValidation.withUnlimited;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ConfigValidationTest {

  private static final String KEY = "setting";
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testDatabaseUsesDefaultOnMalformedOrOutOfRangeValues() {
    final TrimProperties properties = new TrimProperties();
    for (final String value : new String[] {"0", "16", "-1", "2147483648", "1.5", "abc"}) {
      properties.setProperty(KEY, value);
      assertEquals(8, (int) database(properties, KEY, 8, INT, range(1, true, 16, false)));
    }
    properties.setProperty(KEY, "1");
    assertEquals(1, (int) database(properties, KEY, 8, INT, range(1, true, 16, false)));
    properties.setProperty(KEY, "9223372036854775807");
    assertEquals(Long.MAX_VALUE, (long) database(properties, KEY, 8L, LONG, positive()));
    properties.setProperty(KEY, "9223372036854775808");
    assertEquals(8L, (long) database(properties, KEY, 8L, LONG, positive()));
    properties.setProperty(KEY, "no");
    assertTrue(database(properties, KEY, true, BOOLEAN, unrestricted()));
    properties.setProperty(KEY, "-1");
    assertEquals(-1, (int) database(properties, KEY, 8, INT, withUnlimited(nonNegative())));
    properties.setProperty(KEY, "-2");
    assertEquals(8, (int) database(properties, KEY, 8, INT, withUnlimited(nonNegative())));
  }

  @Test
  public void testHotModifiedDatabaseValuesAreStrictlyValidated() throws Exception {
    final File configFile = temporaryFolder.newFile();
    Files.writeString(configFile.toPath(), KEY + "=8\n", StandardCharsets.UTF_8);
    final Properties requestedProperties = new Properties();
    requestedProperties.setProperty(KEY, "0");

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ConfigurationFileUtils.updateConfiguration(
                configFile,
                requestedProperties,
                properties -> database(properties, KEY, 8, INT, positive())));

    assertEquals(KEY + "=8\n", Files.readString(configFile.toPath(), StandardCharsets.UTF_8));
  }

  @Test
  public void testHotModifiedDatabaseAliasIsStrictlyValidated() throws Exception {
    final File configFile = temporaryFolder.newFile();
    Files.writeString(configFile.toPath(), "default_database_level=3\n", StandardCharsets.UTF_8);
    final Properties requestedProperties = new Properties();
    requestedProperties.setProperty("default_database_level", "-1");

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ConfigurationFileUtils.updateConfiguration(
                configFile,
                requestedProperties,
                properties ->
                    databaseAlias(
                        properties,
                        "default_database_level",
                        "default_storage_group_level",
                        1,
                        INT,
                        positive())));

    assertEquals(
        "default_database_level=3\n",
        Files.readString(configFile.toPath(), StandardCharsets.UTF_8));
  }

  @Test
  public void testDatabaseAliasFallsBackToLegacyWhenPrimaryValueIsInvalid() {
    final String key = "default_database_level";
    final String legacyKey = "default_storage_group_level";
    final String previousValue = ConfigurationFileUtils.getAppliedProperties().get(key);
    final TrimProperties properties = new TrimProperties();
    properties.setProperty(key, "abc");
    properties.setProperty(legacyKey, "2");

    try {
      assertEquals(
          2, (int) databaseAlias(properties, key, legacyKey, 1, INT, range(1, true, 16, false)));
      assertEquals("2", properties.getEffectiveAppliedValue(key));
      assertEquals("2", ConfigurationFileUtils.getAppliedProperties().get(key));
    } finally {
      if (previousValue == null) {
        ConfigurationFileUtils.getAppliedProperties().remove(key);
      } else {
        ConfigurationFileUtils.getAppliedProperties().put(key, previousValue);
      }
    }
  }

  @Test
  public void testPercentageDirectoryAndStrictStartup() throws IOException {
    final TrimProperties properties = new TrimProperties();
    properties.setProperty(KEY, "100");
    assertEquals(100, database(properties, KEY, 20.0, DOUBLE, percentage()), 0);
    properties.setProperty(KEY, "1e309");
    assertEquals(20, database(properties, KEY, 20.0, DOUBLE, percentage()), 0);
    properties.setProperty(KEY, "relative/new-folder");
    assertEquals("relative/new-folder", database(properties, KEY, "default", STRING, directory()));
    properties.setProperty(KEY, "first,,second");
    assertEquals("default", database(properties, KEY, "default", STRING, directories(",", false)));
    assertEquals(
        "first,,second", database(properties, KEY, "default", STRING, directories(",", true)));
    properties.setProperty(KEY, "first,second");
    assertEquals(
        "first,second", database(properties, KEY, "default", STRING, directories(",", false)));
    properties.setProperty(KEY, "");
    assertEquals("", database(properties, KEY, "default", STRING, directory(true)));
    assertEquals("default", database(properties, KEY, "default", STRING, directory()));
    properties.setProperty(KEY, "unknown");
    assertEquals("A", startupCritical(properties, KEY, "A", STRING, oneOf(false, "A", "B"), false));
    assertThrows(
        IOException.class,
        () -> startupCritical(properties, KEY, "A", STRING, oneOf(false, "A", "B"), true));
  }

  @Test
  public void testBuiltInPipeParametersAndThirdPartyParameters() {
    final Map<String, String> sink =
        PipeParameterDefinitions.validateSink(
            Map.of(
                "connector.port",
                "6667",
                "sink.batch.enable",
                "FALSE",
                "sink.user-id",
                "-1",
                "sink.cli-hostname",
                "sender",
                "sink.rate-limit-bytes-per-second",
                "-2",
                "sink.enable-send-tsfile-limit",
                "true",
                "sink.tsfile.validation",
                "false",
                "sink.unknown",
                "ignored"));
    assertEquals(
        Map.of(
            "connector.port",
            "6667",
            "sink.batch.enable",
            "FALSE",
            "sink.user-id",
            "-1",
            "sink.cli-hostname",
            "sender",
            "sink.rate-limit-bytes-per-second",
            "-2",
            "sink.enable-send-tsfile-limit",
            "true",
            "sink.tsfile.validation",
            "false"),
        sink);
    final Map<String, String> source =
        Map.of(
            "source", "iotdb-source",
            "source.user-id", "-1",
            "source.cli-hostname", "sender");
    assertEquals(source, PipeParameterDefinitions.validateSource(source));
    final Map<String, String> changingValueProcessor =
        Map.of(
            "processor",
            BuiltinPipePlugin.CHANGING_VALUE_SAMPLING_PROCESSOR.getPipePluginName(),
            "processor.changing-value.compression-deviation",
            "0.5");
    assertEquals(
        changingValueProcessor, PipeParameterDefinitions.validateProcessor(changingValueProcessor));
    assertThrows(
        PipeParameterNotValidException.class,
        () ->
            PipeParameterDefinitions.validateProcessor(
                Map.of(
                    "processor",
                    BuiltinPipePlugin.CHANGING_VALUE_SAMPLING_PROCESSOR.getPipePluginName(),
                    "processor.changing-value.compression-deviation",
                    "-1")));
    final PipeParameterNotValidException error =
        assertThrows(
            PipeParameterNotValidException.class,
            () ->
                PipeParameterDefinitions.validateSink(
                    Map.of("sink.batch.enable", "sensitive-value")));
    assertTrue(error.getMessage().contains("sink.batch.enable"));
    assertFalse(error.getMessage().contains("sensitive-value"));
    final Map<String, String> custom =
        Map.of("processor", "custom", "processor.private-option", "x");
    assertEquals(custom, PipeParameterDefinitions.validateProcessor(custom));
  }

  @Test
  public void testConsensusSourceParameters() {
    final Map<String, String> attributes =
        Map.of(
            "extractor",
            BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
            "extractor.consensus.group-id",
            "DataRegion[1]",
            "extractor.consensus.sender-dn-id",
            "1",
            "extractor.consensus.receiver-dn-id",
            "2");

    assertEquals(attributes, PipeParameterDefinitions.validateSource(attributes));
  }

  @Test
  public void testPipeSourceLooseRangeAliasesAreRetained() {
    final Map<String, String> sourceAttributes =
        Map.of(
            "source",
            BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName(),
            PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY,
            "all");
    assertEquals(sourceAttributes, PipeParameterDefinitions.validateSource(sourceAttributes));

    final Map<String, String> extractorAttributes =
        Map.of(
            "extractor",
            BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName(),
            PipeSourceConstant.EXTRACTOR_LOOSE_RANGE_KEY,
            "all");
    assertEquals(extractorAttributes, PipeParameterDefinitions.validateSource(extractorAttributes));
  }

  @Test
  public void testConsensusSinkParameters() {
    for (final BuiltinPipePlugin plugin :
        new BuiltinPipePlugin[] {
          BuiltinPipePlugin.IOT_CONSENSUS_V2_ASYNC_CONNECTOR,
          BuiltinPipePlugin.PIPE_CONSENSUS_ASYNC_CONNECTOR,
          BuiltinPipePlugin.IOT_CONSENSUS_V2_ASYNC_SINK,
          BuiltinPipePlugin.PIPE_CONSENSUS_ASYNC_SINK
        }) {
      final String prefix = plugin.getPipePluginName().endsWith("connector") ? "connector" : "sink";
      final Map<String, String> attributes =
          Map.of(
              prefix,
              plugin.getPipePluginName(),
              prefix + ".consensus.group-id",
              "1",
              prefix + ".consensus.pipe-name",
              "region-migration",
              prefix + ".ip",
              "127.0.0.1",
              prefix + ".port",
              "6667",
              prefix + ".parallel.tasks",
              "1",
              prefix + ".realtime-first",
              "true");

      assertEquals(attributes, PipeParameterDefinitions.validateSink(attributes));
    }
  }

  @Test
  public void testSubscriptionSinkParameterAliases() {
    final Map<String, String> unprefixed =
        Map.of("sink", "subscription-sink", "topic", "topic-a", "consumer-group", "group-a");
    assertEquals(unprefixed, PipeParameterDefinitions.validateSink(unprefixed));

    final Map<String, String> sinkPrefixed =
        Map.of(
            "sink", "subscription-sink",
            "sink.topic", "topic-b",
            "sink.consumer-group", "group-b");
    assertEquals(sinkPrefixed, PipeParameterDefinitions.validateSink(sinkPrefixed));

    final Map<String, String> connectorPrefixed =
        Map.of(
            "connector", "subscription-sink",
            "connector.topic", "topic-c",
            "connector.consumer-group", "group-c");
    assertEquals(connectorPrefixed, PipeParameterDefinitions.validateSink(connectorPrefixed));
  }

  @Test
  public void testWriteBackSinkIdentityParametersAreValidated() {
    for (final BuiltinPipePlugin plugin :
        new BuiltinPipePlugin[] {
          BuiltinPipePlugin.WRITE_BACK_CONNECTOR, BuiltinPipePlugin.WRITE_BACK_SINK
        }) {
      final String prefix = plugin == BuiltinPipePlugin.WRITE_BACK_CONNECTOR ? "connector" : "sink";
      final Map<String, String> attributes =
          Map.of(
              prefix,
              plugin.getPipePluginName(),
              prefix + ".database",
              "root.write_back",
              prefix + ".user-id",
              "0",
              prefix + ".cli-hostname",
              "sender");

      assertEquals(attributes, PipeParameterDefinitions.validateSink(attributes));
    }
  }

  @Test
  public void testStandardStatisticsProcessorParameters() {
    final Map<String, String> parameters =
        Map.of(
            "processor", BuiltinPipePlugin.STANDARD_STATISTICS_PROCESSOR.getPipePluginName(),
            "processor.output.database", "root.output",
            "processor.output.measurements", "avg,max,min",
            "processor.operators", "avg,max,min",
            "processor.windowing-strategy", "tumbling-time");

    assertEquals(parameters, PipeParameterDefinitions.validateProcessor(parameters));
  }

  @Test
  public void testAggregateProcessorMaxDelaySupportsUnlimited() {
    for (final String delay : new String[] {"-1", "-2"}) {
      final Map<String, String> attributes =
          Map.of(
              "processor",
              BuiltinPipePlugin.AGGREGATE_PROCESSOR.getPipePluginName(),
              "processor.output.max-delay-seconds",
              delay,
              "processor.output.min-report-interval-seconds",
              "-2");
      assertEquals(attributes, PipeParameterDefinitions.validateProcessor(attributes));
    }
  }

  @Test
  public void testSinkBatchMaxDelaySupportsUnlimited() {
    for (final String delayKey : new String[] {"batch.max-delay-seconds", "batch.max-delay-ms"}) {
      for (final String delay : new String[] {"-1", "-2"}) {
        final Map<String, String> attributes =
            Map.of(
                "sink",
                BuiltinPipePlugin.IOTDB_THRIFT_ASYNC_SINK.getPipePluginName(),
                "sink." + delayKey,
                delay);
        assertEquals(attributes, PipeParameterDefinitions.validateSink(attributes));
      }
    }
  }

  @Test
  public void testSourceAcceptsNegativeParserMemoryForRuntimeClamping() {
    final Map<String, String> source =
        Map.of(
            "source",
            BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName(),
            "source.tsfile.parser.pre-allocated-memory",
            "-2");
    assertEquals(source, PipeParameterDefinitions.validateSource(source));
  }

  @Test
  public void testSourceAcceptsNegativeWatermarkIntervalForRuntimeDisable() {
    final Map<String, String> source =
        Map.of(
            "source",
            BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName(),
            "source.watermark-interval-ms",
            "-2");
    assertEquals(source, PipeParameterDefinitions.validateSource(source));
  }

  @Test
  public void testSourceRetainsTopicGeneratedStrictAttribute() {
    final Map<String, String> source =
        Map.of("source", BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName(), "strict", "false");
    assertEquals(source, PipeParameterDefinitions.validateSource(source));
  }

  @Test
  public void testSinkAcceptsNegativeRetryDurationsForRuntimeUnlimited() {
    final Map<String, String> sink =
        Map.of(
            "sink",
            BuiltinPipePlugin.IOTDB_THRIFT_ASYNC_SINK.getPipePluginName(),
            "sink.exception.conflict.retry-max-time-seconds",
            "-2",
            "sink.exception.others.retry-max-time-seconds",
            "-2");
    assertEquals(sink, PipeParameterDefinitions.validateSink(sink));
  }

  @Test
  public void testTimestampPrecisionIsStrictlyValidatedAtStartup() throws IOException {
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("timestamp_precision", "US");

    assertThrows(
        IOException.class,
        () ->
            startupCritical(
                properties,
                "timestamp_precision",
                "ms",
                STRING,
                oneOf(false, "ms", "us", "ns"),
                true));

    properties.setProperty("timestamp_precision", "us");
    assertEquals(
        "us",
        startupCritical(
            properties, "timestamp_precision", "ms", STRING, oneOf(false, "ms", "us", "ns"), true));
  }

  @Test
  public void testTopicParameters() {
    final Map<String, String> valid = Map.of("mode", "live", "strict", "true", "start-time", "-1");
    assertEquals(valid, TopicParameterDefinitions.validate(valid));
    for (final String now : new String[] {"NOW", " now "}) {
      final Map<String, String> nowBounds = Map.of("start-time", now, "end-time", now);
      assertEquals(nowBounds, TopicParameterDefinitions.validate(nowBounds));
    }
    assertEquals(
        Map.of("realtime.mode", "BATCH"),
        TopicParameterDefinitions.validate(Map.of("realtime.mode", "BATCH")));
    assertEquals(
        Map.of("recycle-uncommitted-event-interval-ms", "-2"),
        TopicParameterDefinitions.validate(Map.of("recycle-uncommitted-event-interval-ms", "-2")));
    assertEquals(
        Map.of("source.realtime.mode", "stream"),
        TopicParameterDefinitions.validate(Map.of("source.realtime.mode", "stream")));
    assertThrows(
        SubscriptionException.class,
        () -> TopicParameterDefinitions.validate(Map.of("format", "unsupported")));
    assertThrows(
        SubscriptionException.class,
        () -> TopicParameterDefinitions.validate(Map.of("retention.bytes", "-2")));
    assertEquals(
        Map.of("retention.bytes", "-1"),
        TopicParameterDefinitions.validate(Map.of("retention.bytes", "-1", "typo", "ignored")));
    assertThrows(
        SubscriptionException.class,
        () -> TopicParameterDefinitions.validate(Map.of("retention.bytes", "-2")));
    final Map<String, String> customProcessorUpdate =
        Map.of("processor.private-option", "preserved");
    assertEquals(
        customProcessorUpdate,
        TopicParameterDefinitions.validate(
            customProcessorUpdate, Map.of("processor", "third-party-processor")));
  }

  @Test
  public void testTopicLooseRangeAcceptsLegacyBooleanValues() {
    for (final String value : new String[] {"true", "false"}) {
      final Map<String, String> attributes = Map.of(TopicConstant.LOOSE_RANGE_KEY, value);
      assertEquals(attributes, TopicParameterDefinitions.validate(attributes));
    }
  }

  @Test
  public void testTopicAcceptsNormalizedModesAndCaseInsensitiveFormat() {
    for (final String mode : new String[] {" LIVE ", " CONSENSUS "}) {
      final Map<String, String> attributes =
          Map.of(
              "mode", mode,
              "order-mode", " LEADER-ONLY ",
              "format", "SUBSCRIPTIONRECORDHANDLER");
      assertEquals(attributes, TopicParameterDefinitions.validate(attributes));
    }
  }

  @Test
  public void testInvalidConfigurationDisplaysEffectiveFallback() throws IOException {
    final String key = "load_tsfile_allowed_dirs";
    final String previousValue = ConfigurationFileUtils.getAppliedProperties().get(key);
    final TrimProperties properties = new TrimProperties();
    properties.setProperty(key, "invalid\u0000path");

    try {
      assertEquals("", database(properties, key, "", STRING, directories(",", true)));
      ConfigurationFileUtils.updateAppliedProperties(properties, false);
      assertEquals("", ConfigurationFileUtils.getAppliedProperties().get(key));
    } finally {
      if (previousValue == null) {
        ConfigurationFileUtils.getAppliedProperties().remove(key);
      } else {
        ConfigurationFileUtils.getAppliedProperties().put(key, previousValue);
      }
    }
  }
}
