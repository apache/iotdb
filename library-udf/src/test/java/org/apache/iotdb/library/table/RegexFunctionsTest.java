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

package org.apache.iotdb.library.table;

import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.relational.ScalarFunction;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.library.table.TableUdfTestSupport.record;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

public class RegexFunctionsTest {
  private static Type output(ScalarFunction function, Type... types) {
    return function.analyze(new FunctionArguments(List.of(types), Map.of())).getOutputDataType();
  }

  private static String text(ScalarFunction fn, Object... args) {
    return ((Binary) fn.evaluate(record(args))).getStringValue(StandardCharsets.UTF_8);
  }

  @Test
  public void matchUsesFirstOccurrenceAndRefreshesDynamicPatterns() {
    RegexFunctions.Match match = new RegexFunctions.Match();
    assertEquals(Type.STRING, output(match, Type.TEXT, Type.STRING));
    assertEquals("01", text(match, "泵01-02", "[0-9]+"));
    assertEquals("2", text(match, "x2", "([0-9])", 1));
    assertNull(match.evaluate(record("x", "([0-9])", 1)));
    assertNull(match.evaluate(record("a", "(z)?a", 1)));
    assertNull(match.evaluate(record("a", "(a)", 2)));
    assertNull(match.evaluate(record(null, "a")));
    assertThrows(UDFArgumentNotValidException.class, () -> match.evaluate(record("x", "")));
    assertThrows(UDFArgumentNotValidException.class, () -> output(match, Type.DOUBLE, Type.STRING));
  }

  @Test
  public void splitResolvesTypesByArityAndPreservesInteriorEmptyParts() {
    RegexFunctions.Split split = new RegexFunctions.Split();
    assertEquals(Type.INT32, output(split, Type.STRING, Type.STRING));
    assertEquals(Type.STRING, output(split, Type.STRING, Type.TEXT, Type.INT32));
    assertEquals(3, split.evaluate(record("a,,b,", ",")));
    assertEquals("", text(split, "a,,b,", ",", 1));
    assertEquals("b", text(split, "a,,b,", ",", 2));
    assertNull(split.evaluate(record("a,,b,", ",", 3)));
    assertThrows(UDFArgumentNotValidException.class, () -> split.evaluate(record("x", ",", -1)));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> output(split, Type.STRING, Type.STRING, Type.DATE));
  }

  @Test
  public void replaceExpandsGroupsAndHonorsDirectionOffsetAndLimit() {
    RegexFunctions.Replace replace = new RegexFunctions.Replace();
    assertEquals(Type.STRING, output(replace, Type.STRING, Type.TEXT, Type.STRING));
    assertEquals(
        Type.STRING,
        output(replace, Type.STRING, Type.TEXT, Type.TEXT, Type.INT32, Type.INT32, Type.BOOLEAN));
    String s = "1a2b3c";
    String pattern = "([0-9])";
    assertEquals("[1]a[2]b[3]c", text(replace, s, pattern, "[$1]"));
    assertEquals("1aXb3c", text(replace, s, pattern, "X", 1, 1));
    assertEquals("1a2b[3]c", text(replace, s, pattern, "[$1]", 1, 0, true));
    assertEquals(s, text(replace, s, pattern, "X", 0));
    assertNull(replace.evaluate(record(s, pattern, null)));
    assertThrows(
        UDFArgumentNotValidException.class, () -> replace.evaluate(record(s, pattern, "X", -2)));
    assertThrows(
        UDFArgumentNotValidException.class, () -> replace.evaluate(record(s, pattern, "X", 1, -1)));
    assertThrows(
        UDFArgumentNotValidException.class, () -> output(replace, Type.STRING, Type.STRING));
  }
}
