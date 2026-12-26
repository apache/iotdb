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

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.UnaryColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;

import java.util.Arrays;

public class TrimColumnTransformer extends UnaryColumnTransformer {

  private final byte[] character;

  public TrimColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, String characterStr) {
    super(returnType, childColumnTransformer);
    this.character = characterStr.getBytes(TSFileConfig.STRING_CHARSET);
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (!column.isNull(i)) {
        byte[] currentValue = column.getBinary(i).getValues();
        columnBuilder.writeBinary(new Binary(trim(currentValue, character)));
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (selection[i] && !column.isNull(i)) {
        byte[] currentValue = column.getBinary(i).getValues();
        columnBuilder.writeBinary(new Binary(trim(currentValue, character)));
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  public static byte[] trim(byte[] source, byte[] character) {
    if (source.length == 0 || character.length == 0) {
      return source;
    }
    int start = 0;
    int end = source.length;
    int matched = matchedLength(source, start, end, character, false);
    while (matched > 0) {
      start += matched;
      matched = matchedLength(source, start, end, character, false);
    }
    matched = matchedLength(source, start, end, character, true);
    while (matched > 0) {
      end -= matched;
      matched = matchedLength(source, start, end, character, true);
    }
    return Arrays.copyOfRange(source, start, end);
  }

  /**
   * Returns the byte length of the trim character that {@code source[from, to)} starts with (or
   * ends with, if {@code trailing}), or 0 if there is none. Trim characters are compared as whole
   * UTF-8 sequences, so a multi-byte trim character never matches part of another character.
   * Malformed bytes in the trim set are skipped and never match.
   */
  static int matchedLength(byte[] source, int from, int to, byte[] character, boolean trailing) {
    int i = 0;
    while (i < character.length) {
      int length = utf8Length(character, i);
      if (length == 0) {
        i++;
        continue;
      }
      int offset = trailing ? to - length : from;
      if (length <= to - from
          && Arrays.equals(source, offset, offset + length, character, i, i + length)) {
        return length;
      }
      i += length;
    }
    return 0;
  }

  /**
   * Returns the length of the UTF-8 sequence starting at {@code bytes[i]}, or 0 if it is not a
   * leading byte (C2-F4) followed by enough continuation bytes. Only the structure is checked,
   * which is enough to keep matches on character boundaries.
   */
  private static int utf8Length(byte[] bytes, int i) {
    int b = bytes[i] & 0xFF;
    int length;
    if (b < 0x80) {
      return 1;
    } else if (b >= 0xC2 && b <= 0xDF) {
      length = 2;
    } else if (b >= 0xE0 && b <= 0xEF) {
      length = 3;
    } else if (b >= 0xF0 && b <= 0xF4) {
      length = 4;
    } else {
      return 0;
    }
    if (i + length > bytes.length) {
      return 0;
    }
    for (int j = i + 1; j < i + length; j++) {
      if ((bytes[j] & 0xC0) != 0x80) {
        return 0;
      }
    }
    return length;
  }
}
