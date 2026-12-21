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

import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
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
        LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        rowEx.getMessage());

    final BinaryColumnBuilder builder = new BinaryColumnBuilder(null, 1);
    final IllegalStateException colEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
    Assert.assertEquals(
        LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        colEx.getMessage());
  }

  @Test
  public void testUDTFRegexReplaceBoundsBacktracking() throws Exception {
    for (final boolean reverse : new boolean[] {false, true}) {
      final UDTFRegexReplace udtf = new UDTFRegexReplace();
      final Map<String, String> attrs = new HashMap<>();
      attrs.put("regex", NESTED_QUANTIFIER_REGEX);
      attrs.put("replace", "X");
      attrs.put("reverse", String.valueOf(reverse));
      udtf.beforeStart(
          new UDFParameters(
              Collections.singletonList("s1"), Collections.singletonList(Type.TEXT), attrs),
          new UDTFConfigurations(ZoneId.of("UTC")));

      Assert.assertEquals("xxXyy", udtf.transform(createStringRow(1L, "xxaaasyy")));

      final IllegalStateException rowEx =
          Assert.assertThrows(
              IllegalStateException.class,
              () -> udtf.transform(createStringRow(1L, LONG_MISMATCH_INPUT)));
      Assert.assertEquals(
          LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
          rowEx.getMessage());

      final BinaryColumnBuilder builder = new BinaryColumnBuilder(null, 1);
      final IllegalStateException colEx =
          Assert.assertThrows(
              IllegalStateException.class,
              () ->
                  udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
      Assert.assertEquals(
          LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
          colEx.getMessage());
    }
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
        LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        rowEx.getMessage());

    final IntColumnBuilder builder = new IntColumnBuilder(null, 1);
    final IllegalStateException colEx =
        Assert.assertThrows(
            IllegalStateException.class,
            () -> udtf.transform(new Column[] {createBinaryColumn(LONG_MISMATCH_INPUT)}, builder));
    Assert.assertEquals(
        LibraryUdfMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
        colEx.getMessage());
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
