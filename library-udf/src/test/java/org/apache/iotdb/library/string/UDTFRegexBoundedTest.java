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

package org.apache.iotdb.library.string;

import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class UDTFRegexBoundedTest {

  private static final String NESTED_QUANTIFIER_REGEX = "(a+)+s";
  private static final String LONG_MISMATCH_INPUT = "a".repeat(3000) + "b";

  @Test
  public void testUDTFRegexMatchBoundsBacktracking() throws Exception {
    final UDTFRegexMatch udtf = new UDTFRegexMatch();
    udtf.beforeStart(
        new UDFParameters(
            Collections.singletonList("s1"),
            Collections.singletonList(Type.TEXT),
            Collections.singletonMap("regex", NESTED_QUANTIFIER_REGEX)),
        new UDTFConfigurations(ZoneId.of("UTC")));

    Assert.assertEquals("aaas", udtf.transform(createStringRow(1L, "xxaaasyy")));

    final IllegalStateException rowEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT)));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, rowEx.getMessage());

    final BinaryColumnBuilder builder = new BinaryColumnBuilder(null, 1);
    final IllegalStateException colEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, colEx.getMessage());
  }

  @Test
  public void testUDTFRegexReplaceBoundsBacktracking() throws Exception {
    for (final boolean reverse : new boolean[] {false, true}) {
      final UDTFRegexReplace udtf =
          createRegexReplace(NESTED_QUANTIFIER_REGEX, "X", -1, 0, reverse);

      Assert.assertEquals("xxXyy", udtf.transform(createStringRow(1L, "xxaaasyy")));

      final IllegalStateException rowEx =
          Assert.assertThrows(
              IllegalStateException.class,
              () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT)));
      Assert.assertEquals(
          UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, rowEx.getMessage());

      final BinaryColumnBuilder builder = new BinaryColumnBuilder(null, 1);
      final IllegalStateException colEx =
          Assert.assertThrows(
              IllegalStateException.class,
              () ->
                  udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
      Assert.assertEquals(
          UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, colEx.getMessage());
    }
  }

  @Test
  public void testUDTFRegexReplaceOffsetLimitBackreferencesAndLargeBenignInput() throws Exception {
    // Forward & reverse offset/limit semantics
    Assert.assertEquals(
        "a1bXcXd4",
        createRegexReplace("\\d", "X", 2, 1, false).transform(createStringRow(1L, "a1b2c3d4")));
    Assert.assertEquals(
        "a1bXcXd4",
        createRegexReplace("\\d", "X", 2, 1, true).transform(createStringRow(1L, "a1b2c3d4")));
    Assert.assertEquals(
        "a1b2c3d4",
        createRegexReplace("\\d", "X", 0, 0, false).transform(createStringRow(1L, "a1b2c3d4")));
    Assert.assertEquals(
        "a1b2c3d4",
        createRegexReplace("\\d", "X", 2, 10, true).transform(createStringRow(1L, "a1b2c3d4")));

    // Group backreferences ($1, named ${num}, escaped \$ and \\)
    Assert.assertEquals(
        "[cluster-24] [SUCCESS]",
        createRegexReplace("192\\.168\\.0\\.(\\d+)", "cluster-$1", -1, 0, false)
            .transform(createStringRow(1L, "[192.168.0.24] [SUCCESS]")));
    Assert.assertEquals(
        "[\\$24]",
        createRegexReplace("192\\.168\\.0\\.(?<num>\\d+)", "\\\\\\$${num}", -1, 0, true)
            .transform(createStringRow(1L, "[192.168.0.24]")));
    Assert.assertEquals(
        "x249",
        createRegexReplace("(\\d+)", "x$19", -1, 0, false).transform(createStringRow(1L, "24")));
    Assert.assertEquals(
        "x", createRegexReplace("a(b)?", "x$1", -1, 0, false).transform(createStringRow(1L, "a")));
    for (final String badReplacement : new String[] {"\\", "$", "$x", "${unclosed"}) {
      Assert.assertThrows(
          IllegalArgumentException.class,
          () ->
              createRegexReplace("(a)", badReplacement, -1, 0, false)
                  .transform(createStringRow(1L, "a")));
    }

    // Benign >500KB TEXT input succeeds under default 1,000,000 threshold because single-pass
    // replacement copies unmatched slices directly from the raw String.
    final String largeBenign = "z".repeat(700_000) + "target";
    final String expectedLarge = "z".repeat(700_000) + "OK";
    for (final boolean reverse : new boolean[] {false, true}) {
      Assert.assertEquals(
          expectedLarge,
          createRegexReplace("target", "OK", -1, 0, reverse)
              .transform(createStringRow(1L, largeBenign)));
    }

    // Single-pass budget check: a 70-char linear scan succeeds under threshold=100 (whereas a
    // 2-pass matcher would exceed 100 accesses).
    final int original = TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();
    try {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(100);
      final String mediumInput = "z".repeat(60) + "target";
      final String expectedMedium = "z".repeat(60) + "OK";
      for (final boolean reverse : new boolean[] {false, true}) {
        Assert.assertEquals(
            expectedMedium,
            createRegexReplace("target", "OK", -1, 0, reverse)
                .transform(createStringRow(1L, mediumInput)));
      }
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(original);
    }
  }

  @Test
  public void testUDTFRegexReplaceInvalidGroupReferences() throws Exception {
    for (final boolean reverse : new boolean[] {false, true}) {
      assertIllegalGroupReference(
          Assert.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createRegexReplace("(a)", "$2", -1, 0, reverse)
                      .transform(createStringRow(1L, "a"))));
      assertIllegalGroupReference(
          Assert.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createRegexReplace("(?<first>a)", "${missing}", -1, 0, reverse)
                      .transform(createStringRow(1L, "a"))));
    }
  }

  @Test
  public void testUDTFRegexReplaceReverseSkipsUnselectedMatches() throws Exception {
    // offset excludes every match, so invalid replacement references must not be expanded
    Assert.assertEquals(
        "a1b2",
        createRegexReplace("(\\d)", "$2", -1, 2, true).transform(createStringRow(1L, "a1b2")));
    Assert.assertEquals(
        "a1b2",
        createRegexReplace("(?<digit>\\d)", "${missing}", -1, 2, true)
            .transform(createStringRow(1L, "a1b2")));

    for (final boolean reverse : new boolean[] {false, true}) {
      assertIllegalGroupReference(
          Assert.assertThrows(
              IllegalArgumentException.class,
              () ->
                  createRegexReplace("(\\d)", "$2", 1, 1, reverse)
                      .transform(createStringRow(1L, "a1b2"))));
    }
  }

  private static void assertIllegalGroupReference(IllegalArgumentException exception) {
    Assert.assertEquals(
        LibraryUdfMessages.EXCEPTION_ILLEGAL_GROUP_REFERENCE_72F92CDE, exception.getMessage());
  }

  @Test
  public void testUDTFRegexSplitBoundsBacktracking() throws Exception {
    final UDTFRegexSplit udtf = new UDTFRegexSplit();
    udtf.beforeStart(
        new UDFParameters(
            Collections.singletonList("s1"),
            Collections.singletonList(Type.TEXT),
            Collections.singletonMap("regex", NESTED_QUANTIFIER_REGEX)),
        new UDTFConfigurations(ZoneId.of("UTC")));

    Assert.assertEquals(2, udtf.transform(createStringRow(1L, "xxaaasyy")));

    final IllegalStateException rowEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT)));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, rowEx.getMessage());

    final IntColumnBuilder builder = new IntColumnBuilder(null, 1);
    final IllegalStateException colEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
    Assert.assertEquals(
        UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728, colEx.getMessage());
  }

  private static UDTFRegexReplace createRegexReplace(
      final String regex,
      final String replace,
      final int limit,
      final int offset,
      final boolean reverse)
      throws Exception {
    final UDTFRegexReplace udtf = new UDTFRegexReplace();
    final Map<String, String> attrs = new HashMap<>();
    attrs.put("regex", regex);
    attrs.put("replace", replace);
    attrs.put("limit", String.valueOf(limit));
    attrs.put("offset", String.valueOf(offset));
    attrs.put("reverse", String.valueOf(reverse));
    udtf.beforeStart(
        new UDFParameters(
            Collections.singletonList("s1"), Collections.singletonList(Type.TEXT), attrs),
        new UDTFConfigurations(ZoneId.of("UTC")));
    return udtf;
  }

  private static Column createBinaryColumn(final String value) {
    return new BinaryColumn(
        1, Optional.empty(), new Binary[] {new Binary(value, TSFileConfig.STRING_CHARSET)});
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
}
