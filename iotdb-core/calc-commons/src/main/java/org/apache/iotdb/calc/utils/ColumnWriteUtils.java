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

package org.apache.iotdb.calc.utils;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;

/** Utilities for copying column values into a {@link ColumnBuilder}. */
public class ColumnWriteUtils {

  private ColumnWriteUtils() {}

  /**
   * Writes the value at {@code index} of {@code column} into {@code builder}.
   *
   * <p>VARIANT columns wrapped by {@link RunLengthEncodedColumn}/{@link DictionaryColumn} are
   * unwrapped and their inner position is resolved before writing; other columns keep the original
   * direct write.
   */
  public static void writeValue(ColumnBuilder builder, Column column, int index) {
    if (column.getDataType() != TSDataType.VARIANT) {
      builder.write(column, index);
      return;
    }
    Column source = column;
    int sourceIndex = index;
    while (true) {
      if (source instanceof RunLengthEncodedColumn rle) {
        source = rle.getValue();
        sourceIndex = 0;
      } else if (source instanceof DictionaryColumn dictionary) {
        sourceIndex = dictionary.getId(sourceIndex);
        source = dictionary.getDictionary();
      } else {
        break;
      }
    }
    builder.write(source, sourceIndex);
  }
}
