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

package org.apache.iotdb.calc.execution.operator.process.join.merge;

import org.apache.iotdb.calc.utils.datastructure.SortKey;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.junit.Assert.assertEquals;

public class VariantSortComparatorTest {

  private static TsBlock buildVariantBlock() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 5);
    builder.writeInt(5).writeLong(3L).writeLong(9L).appendNull().writeInt(1);
    return new TsBlock(new TimeColumn(5, new long[] {0, 1, 2, 3, 4}), builder.build());
  }

  private static int[] sortedRowIndices(
      TsBlock block, SortOrder sortOrder, TSDataType declaredType) {
    List<SortKey> keys = new ArrayList<>();
    for (int i = 0; i < block.getPositionCount(); i++) {
      keys.add(new SortKey(block, i));
    }
    Comparator<SortKey> comparator =
        MergeSortComparator.getComparatorForTable(
            List.of(sortOrder), List.of(0), List.of(declaredType));
    keys.sort(comparator);
    int[] rows = new int[keys.size()];
    for (int i = 0; i < keys.size(); i++) {
      rows[i] = keys.get(i).rowIndex;
    }
    return rows;
  }

  @Test
  public void testNumericVariantOrderedByRefinedSuperType() {
    TsBlock block = buildVariantBlock();

    // Rows: 5 (INT32), 3 (INT64), 9 (INT64), null, 1 (INT32), declared superType INT64.
    int[] rows = sortedRowIndices(block, SortOrder.ASC_NULLS_LAST, TSDataType.INT64);
    assertEquals(List.of(4, 1, 0, 2, 3), toList(rows));

    rows = sortedRowIndices(block, SortOrder.DESC_NULLS_FIRST, TSDataType.INT64);
    assertEquals(List.of(3, 2, 0, 1, 4), toList(rows));
  }

  @Test
  public void testTextVariantOrderedByRefinedSuperType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeBinary(TSDataType.TEXT, new Binary("b", StandardCharsets.UTF_8));
    builder.writeBinary(TSDataType.TEXT, new Binary("a", StandardCharsets.UTF_8));
    builder.writeBinary(TSDataType.TEXT, new Binary("c", StandardCharsets.UTF_8));
    TsBlock block = new TsBlock(new TimeColumn(3, new long[] {0, 1, 2}), builder.build());

    int[] rows = sortedRowIndices(block, SortOrder.ASC_NULLS_LAST, TSDataType.TEXT);
    assertEquals(List.of(1, 0, 2), toList(rows));
  }

  @Test
  public void testSortOutputRebuildReadsVariantByDeclaredType() {
    // Sort operators rebuild rows into typed builders and spill through them; both go through
    // ColumnBuilder.write(Column, index) with the declared superType.
    TsBlock block = buildVariantBlock();
    Column variantColumn = block.getColumn(0);

    LongColumnBuilder builder = new LongColumnBuilder(null, 5);
    builder.write(variantColumn, 0).write(variantColumn, 1).write(variantColumn, 2);
    Column rebuilt = builder.build();
    assertEquals(5L, rebuilt.getLong(0));
    assertEquals(3L, rebuilt.getLong(1));
    assertEquals(9L, rebuilt.getLong(2));
  }

  private static List<Integer> toList(int[] rows) {
    List<Integer> list = new ArrayList<>(rows.length);
    for (int row : rows) {
      list.add(row);
    }
    return list;
  }
}
