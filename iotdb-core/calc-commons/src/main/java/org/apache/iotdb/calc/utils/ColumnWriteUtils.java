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
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;

/** Utilities for copying column values into a {@link ColumnBuilder}. */
public class ColumnWriteUtils {

  private ColumnWriteUtils() {}

  /**
   * Writes the non-null value at {@code index} of {@code column} into {@code builder}.
   *
   * <p>{@link VariantColumnBuilder#write(Column, int)} casts the column to {@code VariantColumn},
   * which fails for a VARIANT column wrapped by a {@code RunLengthEncodedColumn} (e.g. a filled
   * constant/previous value) or a {@code DictionaryColumn}. This resolves the wrapped column and
   * its inner position before writing, so copying a wrapped VARIANT column works; any other builder
   * or column keeps the original direct write.
   */
  public static void writeValue(ColumnBuilder builder, Column column, int index) {
    if (column.isNull(index)) {
      builder.appendNull();
      return;
    }
    if (!(builder instanceof VariantColumnBuilder)) {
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
    if (source instanceof VariantColumn variant) {
      builder.write(variant, sourceIndex);
    } else {
      builder.writeTsPrimitiveType(column.getTsPrimitiveType(index));
    }
  }
}
