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
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.junit.Test;

import java.util.Optional;

import static org.junit.Assert.assertEquals;

public class ColumnWriteUtilsTest {

  private static Column buildTwoRowVariant() {
    // INT32 7, INT64 42
    return new VariantColumnBuilder(null, 2).writeInt(7).writeLong(42L).build();
  }

  @Test
  public void testWriteWrappedVariantColumn() {
    // FILL METHOD CONSTANT produces a RunLengthEncodedColumn wrapping a single-row VariantColumn
    Column single = new VariantColumnBuilder(null, 1).writeInt(7).build();
    Column wrapped = new RunLengthEncodedColumn(single, 3);
    VariantColumnBuilder target = new VariantColumnBuilder(null, 3);
    for (int i = 0; i < 3; i++) {
      ColumnWriteUtils.writeValue(target, wrapped, i);
    }
    Column result = target.build();
    assertEquals(3, result.getPositionCount());
    for (int i = 0; i < 3; i++) {
      assertEquals(TSDataType.INT32, result.getTsPrimitiveType(i).getDataType());
      assertEquals(7, result.getInt(i));
    }
  }

  @Test
  public void testWriteDictionaryWrappedVariantColumn() {
    Column dictionary = DictionaryColumn.create(2, buildTwoRowVariant(), new int[] {1, 0});
    VariantColumnBuilder target = new VariantColumnBuilder(null, 2);
    for (int i = 0; i < 2; i++) {
      ColumnWriteUtils.writeValue(target, dictionary, i);
    }
    Column result = target.build();
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(0).getDataType());
    assertEquals(42L, result.getLong(0));
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(1).getDataType());
    assertEquals(7, result.getInt(1));
  }

  @Test(expected = ClassCastException.class)
  public void testRejectNonVariantColumnForVariantBuilder() {
    ColumnWriteUtils.writeValue(
        new VariantColumnBuilder(null, 1),
        new IntColumn(1, Optional.empty(), new int[] {7}),
        0);
  }

  @Test
  public void testWritePlainVariantColumn() {
    Column column = buildTwoRowVariant();
    VariantColumnBuilder target = new VariantColumnBuilder(null, 2);
    for (int i = 0; i < 2; i++) {
      ColumnWriteUtils.writeValue(target, column, i);
    }
    Column result = target.build();
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(7, result.getInt(0));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(1).getDataType());
    assertEquals(42L, result.getLong(1));
  }
}
