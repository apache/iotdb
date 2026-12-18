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
   */
  static int matchedLength(byte[] source, int from, int to, byte[] character, boolean trailing) {
    int i = 0;
    while (i < character.length) {
      int length = utf8Length(character[i]);
      if (i + length > character.length) {
        // incomplete sequence at the end of the trim set
        return 0;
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

  private static int utf8Length(byte leadingByte) {
    if ((leadingByte & 0xE0) == 0xC0) {
      return 2;
    }
    if ((leadingByte & 0xF0) == 0xE0) {
      return 3;
    }
    if ((leadingByte & 0xF8) == 0xF0) {
      return 4;
    }
    // ASCII, or an invalid leading byte that is matched on its own
    return 1;
  }
}
