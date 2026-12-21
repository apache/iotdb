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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternNode;
import org.apache.iotdb.commons.path.PathPatternUtil;
import org.apache.iotdb.commons.path.fa.IFAState;
import org.apache.iotdb.commons.path.fa.IFATransition;
import org.apache.iotdb.commons.path.fa.nfa.SimpleNFA;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.udf.builtin.UDTFMatches;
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

import java.lang.reflect.Proxy;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashSet;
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

    final IllegalStateException shortEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () ->
                RegexUtils.matches(Pattern.compile(EXPONENTIAL_SHORT_REGEX), SHORT_MISMATCH_INPUT));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, shortEx.getMessage());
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
  public void testCommonDescriptorLoadsPatternMatchingThreshold() throws Exception {
    final int original = TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();
    try {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("pattern_matching_threshold", "12345");
      CommonDescriptor.getInstance().loadCommonProps(properties);
      Assert.assertEquals(
          12345, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(original);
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

  @Test
  public void testTablePatternBoundsRegexMatching() {
    final TablePattern pattern =
        new TablePattern(true, EXPONENTIAL_SHORT_REGEX, EXPONENTIAL_SHORT_REGEX);

    Assert.assertTrue(pattern.matchesDatabase("aaas"));
    Assert.assertTrue(pattern.matchesTable("aaas"));

    Assert.assertThrows(
        IllegalStateException.class, () -> pattern.matchesDatabase(SHORT_MISMATCH_INPUT));
    Assert.assertThrows(
        IllegalStateException.class, () -> pattern.matchesTable(SHORT_MISMATCH_INPUT));

    final TablePattern dbOnlyPattern = new TablePattern(true, EXPONENTIAL_SHORT_REGEX, null);
    Assert.assertThrows(
        IllegalStateException.class, () -> dbOnlyPattern.coversDb(SHORT_MISMATCH_INPUT));
  }

  @Test
  public void testPathPatternWildcardMatchingIsBounded() throws Exception {
    final String wildcardBacktrackPattern = "*a*a*a*a*a*a*a*a*s";

    Assert.assertTrue(PathPatternUtil.isNodeMatch(wildcardBacktrackPattern, "aaaaaaaas"));
    Assert.assertThrows(
        IllegalStateException.class,
        () -> PathPatternUtil.isNodeMatch(wildcardBacktrackPattern, SHORT_MISMATCH_INPUT));

    final PathPatternNode<Void, PathPatternNode.VoidSerializer> root =
        new PathPatternNode<>("root", HashSet::new, PathPatternNode.VoidSerializer.getInstance());
    root.addChild(
        new PathPatternNode<>(
            wildcardBacktrackPattern, HashSet::new, PathPatternNode.VoidSerializer.getInstance()));
    Assert.assertEquals(1, root.getMatchChildren("aaaaaaaas").size());
    Assert.assertThrows(
        IllegalStateException.class, () -> root.getMatchChildren(SHORT_MISMATCH_INPUT));

    final SimpleNFA nfa =
        new SimpleNFA(new PartialPath(new String[] {"root", wildcardBacktrackPattern}), false);
    final IFAState rootState =
        nfa.getNextState(
            nfa.getInitialState(),
            nfa.getPreciseMatchTransition(nfa.getInitialState()).get("root"));
    final IFATransition regexTransition = nfa.getFuzzyMatchTransitionIterator(rootState).next();
    Assert.assertTrue(regexTransition.isMatch("aaaaaaaas"));
    Assert.assertThrows(
        IllegalStateException.class, () -> regexTransition.isMatch(SHORT_MISMATCH_INPUT));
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
