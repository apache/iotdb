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

package org.apache.iotdb.calc.transformation.dag.column.unary.scalar;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class TrimColumnTransformerTest {

  private static final String FULL_WIDTH_SPACE = "　";

  private static byte[] bytes(String s) {
    return s.getBytes(TSFileConfig.STRING_CHARSET);
  }

  private static String trim(String source, String character) {
    return new String(
        TrimColumnTransformer.trim(bytes(source), bytes(character)), TSFileConfig.STRING_CHARSET);
  }

  private static String ltrim(String source, String character) {
    return new String(
        LTrimColumnTransformer.ltrim(bytes(source), bytes(character)), TSFileConfig.STRING_CHARSET);
  }

  private static String rtrim(String source, String character) {
    return new String(
        RTrimColumnTransformer.rtrim(bytes(source), bytes(character)), TSFileConfig.STRING_CHARSET);
  }

  @Test
  public void asciiTrimSetIsUnchanged() {
    assertEquals("bc", trim("abcd", "axd"));
    assertEquals("Test", trim("xyTestxy", "xy"));
    assertEquals("Test", trim("  Test  ", " "));
    assertEquals("Test  ", ltrim("  Test  ", " "));
    assertEquals("  Test", rtrim("  Test  ", " "));
    assertEquals("", trim("aaaa", "a"));
    assertEquals("", ltrim("aaaa", "a"));
    assertEquals("", rtrim("aaaa", "a"));
    assertEquals("第一", trim(" 第一 ", " "));
  }

  @Test
  public void multiByteTrimCharacterDoesNotCutOtherCharacters() {
    // U+3000 is E3 80 80; '一' is E4 B8 80 and '「' is E3 80 8C, so a byte-wise match cuts them.
    assertEquals("第一", trim("第一", FULL_WIDTH_SPACE));
    assertEquals("第一", rtrim("第一", FULL_WIDTH_SPACE));
    assertEquals("「A」", trim("「A」", FULL_WIDTH_SPACE));
    assertEquals("「A」", ltrim("「A」", FULL_WIDTH_SPACE));
    assertEquals("è", trim("è", "é"));
    assertEquals("è", ltrim("è", "é"));
    assertEquals("è", rtrim("è", "é"));
  }

  @Test
  public void multiByteTrimCharacterIsRemovedWhole() {
    assertEquals("一", trim("一" + FULL_WIDTH_SPACE, FULL_WIDTH_SPACE));
    assertEquals("一", rtrim("一" + FULL_WIDTH_SPACE, FULL_WIDTH_SPACE));
    assertEquals("第一", trim("　　第一　", FULL_WIDTH_SPACE));
    assertEquals("第一　", ltrim("　第一　", FULL_WIDTH_SPACE));
    assertEquals("　第一", rtrim("　第一　", FULL_WIDTH_SPACE));
    assertEquals("", trim("　　", FULL_WIDTH_SPACE));
    assertEquals("A", trim("😀A😀", "😀"));
  }

  @Test
  public void mixedTrimSet() {
    assertEquals("A", trim(" 「　A　」 ", " 「」　"));
    assertEquals("A　」 ", ltrim(" 「　A　」 ", " 「　"));
    assertEquals(" 「　A", rtrim(" 「　A　」 ", " 」　"));
  }

  @Test
  public void invalidUtf8IsHandledSafely() {
    byte[] truncated = {(byte) 0xE4, (byte) 0xB8};
    assertArrayEquals(truncated, TrimColumnTransformer.trim(truncated, bytes(FULL_WIDTH_SPACE)));
    assertArrayEquals(truncated, LTrimColumnTransformer.ltrim(truncated, bytes(FULL_WIDTH_SPACE)));
    assertArrayEquals(truncated, RTrimColumnTransformer.rtrim(truncated, bytes(FULL_WIDTH_SPACE)));
    // A trim set that ends in an incomplete sequence never matches that fragment.
    byte[] source = bytes("第一");
    byte[] incomplete = {(byte) 0xE3, (byte) 0x80};
    assertArrayEquals(source, TrimColumnTransformer.trim(source, incomplete));
    // A valid trim character never matches part of a malformed source value.
    byte[] malformedSource = {(byte) 0xC3, 0x41};
    assertArrayEquals(malformedSource, TrimColumnTransformer.trim(malformedSource, bytes("é")));
  }

  @Test
  public void malformedTrimSetBytesNeverMatch() {
    byte[] source = bytes("第一");
    // A stray continuation byte must not cut the trailing 0x80 of '一'.
    byte[] continuation = {(byte) 0x80};
    assertArrayEquals(source, TrimColumnTransformer.trim(source, continuation));
    assertArrayEquals(source, RTrimColumnTransformer.rtrim(source, continuation));
    // Invalid leads (C0, C1, F5-FF) and leads without continuation bytes are skipped on their own,
    // so the ASCII bytes after them still count as trim characters.
    byte[] trimSet = {(byte) 0xC0, 'A', (byte) 0xF5, 'B', (byte) 0xE3, 'C', (byte) 0xFF};
    assertArrayEquals(bytes("x"), TrimColumnTransformer.trim(bytes("ABCxCBA"), trimSet));
    assertArrayEquals(
        bytes("x"),
        TrimColumnTransformer.trim(
            bytes("　x　"), new byte[] {(byte) 0x80, (byte) 0xE3, (byte) 0x80, (byte) 0x80}));
  }
}
