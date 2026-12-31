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

package org.apache.iotdb.commons.utils;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.commons.udf.builtin.UDTFMatches;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BooleanColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.ZoneId;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class RegexUtilsTest {

  private static final String NESTED_QUANTIFIER_REGEX = "(a+)+s";
  private static final String EXPONENTIAL_SHORT_REGEX = "((a*)*)*s";
  private static final String LONG_MISMATCH_INPUT = "a".repeat(3000) + "b";
  private static final String SHORT_MISMATCH_INPUT = "a".repeat(30) + "b";

  @Test
  public void testBenignMatchesFindGroupAndSplit() {
    final Pattern pattern = Pattern.compile("([a-z]+)-(\\d+)");
    Assert.assertTrue(RegexUtils.matches(pattern, "abc-123"));
    Assert.assertFalse(RegexUtils.matches(pattern, "abc-xyz"));
    Assert.assertTrue(RegexUtils.matches("a+b", "aaaaab"));
    Assert.assertTrue(RegexUtils.find(pattern, "prefix abc-42 suffix"));

    final Matcher matcher = RegexUtils.matcher(pattern, "abc-123");
    Assert.assertTrue(matcher.matches());
    Assert.assertEquals("abc", matcher.group(1));
    Assert.assertEquals("123", matcher.group(2));

    Assert.assertArrayEquals(
        new String[] {"a", "b", "c"}, RegexUtils.split(Pattern.compile(","), "a,b,c"));
  }

  @Test
  public void testNullInputThrowsNullPointerException() {
    Assert.assertThrows(
        NullPointerException.class, () -> RegexUtils.matches(Pattern.compile("a"), null));
  }

  @Test
  public void testNestedQuantifierExceedsDefaultThreshold() {
    final IllegalStateException longEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () ->
                RegexUtils.matches(Pattern.compile(NESTED_QUANTIFIER_REGEX), LONG_MISMATCH_INPUT));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, longEx.getMessage());
    Assert.assertTrue(RegexUtils.isPatternAccessThresholdExceeded(longEx));

    final IllegalStateException shortEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () ->
                RegexUtils.matches(Pattern.compile(EXPONENTIAL_SHORT_REGEX), SHORT_MISMATCH_INPUT));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, shortEx.getMessage());
    Assert.assertTrue(RegexUtils.isPatternAccessThresholdExceeded(shortEx));
    Assert.assertTrue(
        RegexUtils.isPatternAccessThresholdExceeded(
            new IllegalStateException("Pattern access threshold exceeded")));
    Assert.assertFalse(
        RegexUtils.isPatternAccessThresholdExceeded(new IllegalStateException("other error")));
    Assert.assertFalse(
        RegexUtils.isPatternAccessThresholdExceeded(
            new IllegalArgumentException("Pattern access threshold exceeded")));
  }

  @Test
  public void testCustomThresholdFromTSFileConfig() {
    final int original = TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();
    try {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(5);
      Assert.assertTrue(RegexUtils.matches(Pattern.compile("abc"), "abc"));
      final IllegalStateException ex =
          Assert.assertThrows(
              IllegalStateException.class,
              () -> RegexUtils.matches(Pattern.compile("a+"), "aaaaaaaaaa"));
      Assert.assertEquals(
          UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, ex.getMessage());
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(original);
    }
  }

  @Test
  public void testCommonDescriptorLoadsResetsAndValidatesPatternMatchingThreshold()
      throws Exception {
    final Map<String, ConfigurationFileUtils.DefaultConfigurationItem> items =
        ConfigurationFileUtils.getConfigurationItemsFromTemplate(false);
    final ConfigurationFileUtils.DefaultConfigurationItem item =
        items.get("pattern_matching_threshold");
    Assert.assertNotNull(item);
    Assert.assertEquals(ConfigurationFileUtils.EffectiveModeType.HOT_RELOAD, item.effectiveMode);
    Assert.assertEquals("1000000", item.value);

    final CommonDescriptor descriptor = CommonDescriptor.getInstance();
    final int original = TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();
    try {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("pattern_matching_threshold", "12345");
      Assert.assertEquals(12345, descriptor.loadPatternMatchingThreshold(properties));
      Assert.assertEquals(
          12345, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Removing the property on reload restores the template default (1000000).
      Assert.assertEquals(1000000, descriptor.loadPatternMatchingThreshold(new TrimProperties()));
      Assert.assertEquals(
          1000000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Non-positive values are rejected without mutating the current config.
      descriptor.loadPatternMatchingThreshold(properties);
      for (final String badValue : new String[] {"0", "-1", "-100"}) {
        final TrimProperties invalid = new TrimProperties();
        invalid.setProperty("pattern_matching_threshold", badValue);
        Assert.assertThrows(
            IOException.class, () -> descriptor.loadPatternMatchingThreshold(invalid));
      }
      Assert.assertEquals(
          12345, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(original);
    }
  }

  @Test
  public void testThresholdStatusesDoNotRetryWhenUnknownErrorRetryEnabled() {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final boolean originalRetry = config.isRetryForUnknownErrors();
    final NodeStatus originalStatus = config.getNodeStatus();
    try {
      config.setNodeStatus(NodeStatus.Running);
      config.setRetryForUnknownErrors(true);
      Assert.assertFalse(
          StatusUtils.needRetry(new TSStatus(TSStatusCode.SEMANTIC_ERROR.getStatusCode())));
      Assert.assertFalse(
          StatusUtils.needRetry(new TSStatus(TSStatusCode.EXECUTE_UDF_ERROR.getStatusCode())));
    } finally {
      config.setRetryForUnknownErrors(originalRetry);
      config.setNodeStatus(originalStatus);
    }
  }

  @Test
  public void testUDTFMatchesBoundsAllTransformPaths() throws Exception {
    final UDTFMatches udtf = new UDTFMatches();
    udtf.beforeStart(
        new UDFParameters(
            Collections.singletonList("s1"),
            Collections.singletonList(Type.TEXT),
            Collections.singletonMap("regex", NESTED_QUANTIFIER_REGEX)),
        new UDTFConfigurations(ZoneId.of("UTC")));

    // Benign match still works across all three overloads
    final AtomicBoolean collected = new AtomicBoolean(false);
    final PointCollector collector = createBooleanCollector(collected);
    udtf.transform(createStringRow(1L, "aaas"), collector);
    Assert.assertTrue(collected.get());
    Assert.assertEquals(Boolean.TRUE, udtf.transform(createStringRow(1L, "aaas")));

    final BinaryColumn benignColumn =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary("aaas", TSFileConfig.STRING_CHARSET)});
    final BooleanColumnBuilder benignBuilder = new BooleanColumnBuilder(null, 1);
    udtf.transform(new Column[] {benignColumn}, benignBuilder);
    Assert.assertTrue(benignBuilder.build().getBoolean(0));

    // Pathological input exceeds pattern_matching_threshold on every transform overload
    final IllegalStateException rowCollectorEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT), collector));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        rowCollectorEx.getMessage());

    final IllegalStateException rowEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT)));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, rowEx.getMessage());

    final BinaryColumn badColumn =
        new BinaryColumn(
            1,
            Optional.empty(),
            new Binary[] {new Binary(LONG_MISMATCH_INPUT, TSFileConfig.STRING_CHARSET)});
    final BooleanColumnBuilder badBuilder = new BooleanColumnBuilder(null, 1);
    final IllegalStateException columnEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(new Column[] {badColumn}, badBuilder));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, columnEx.getMessage());
  }

  private static Row createStringRow(final long time, final String value) {
    return (Row)
        Proxy.newProxyInstance(
            Row.class.getClassLoader(),
            new Class<?>[] {Row.class},
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "getTime":
                  return time;
                case "getString":
                  return value;
                case "isNull":
                  return value == null;
                case "size":
                  return 1;
                default:
                  throw new UnsupportedOperationException(method.getName());
              }
            });
  }

  private static PointCollector createBooleanCollector(final AtomicBoolean output) {
    return (PointCollector)
        Proxy.newProxyInstance(
            PointCollector.class.getClassLoader(),
            new Class<?>[] {PointCollector.class},
            (proxy, method, args) -> {
              if ("putBoolean".equals(method.getName())) {
                output.set((Boolean) args[1]);
                return null;
              }
              throw new UnsupportedOperationException(method.getName());
            });
  }
}
