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

package org.apache.iotdb.calc.transformation.dag.column.multi;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.BooleanType;
import org.apache.tsfile.utils.Binary;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Evaluates string tuple IN when the predicate cannot be resolved by device lookup. */
public class RowInColumnTransformer extends MultiColumnTransformer {
  private final Set<List<Binary>> keys = new HashSet<>();
  private final Set<List<Binary>> nullableKeys = new LinkedHashSet<>();

  public RowInColumnTransformer(List<ColumnTransformer> inputs, List<List<Binary>> tuples) {
    super(BooleanType.BOOLEAN, inputs);
    for (List<Binary> tuple : tuples) {
      if (tuple.stream().anyMatch(Objects::isNull)) {
        nullableKeys.add(tuple);
      } else {
        keys.add(tuple);
      }
    }
  }

  @Override
  protected void checkType() {
    // Query analysis enforces string columns and same-width literal rows.
  }

  @Override
  protected void doTransform(List<Column> columns, ColumnBuilder builder, int count) {
    doTransform(columns, builder, count, null);
  }

  @Override
  protected void doTransform(
      List<Column> columns, ColumnBuilder builder, int count, boolean[] selection) {
    List<Binary> row = new ArrayList<>(columns.size());
    for (int i = 0; i < count; i++) {
      if (selection != null && !selection[i]) {
        builder.appendNull();
        continue;
      }
      row.clear();
      boolean hasNull = false;
      for (Column column : columns) {
        Binary value = column.isNull(i) ? null : column.getBinary(i);
        row.add(value);
        hasNull |= value == null;
      }
      if (!hasNull && keys.contains(row)) {
        builder.writeBoolean(true);
      } else if (mayMatch(row, nullableKeys) || (hasNull && mayMatch(row, keys))) {
        builder.appendNull();
      } else {
        builder.writeBoolean(false);
      }
    }
  }

  // With a NULL on either side, a row comparison is UNKNOWN unless a known pair differs.
  private static boolean mayMatch(List<Binary> row, Iterable<List<Binary>> candidates) {
    for (List<Binary> key : candidates) {
      boolean compatible = true;
      for (int i = 0; i < row.size(); i++) {
        Binary left = row.get(i);
        Binary right = key.get(i);
        if (left != null && right != null && !left.equals(right)) {
          compatible = false;
          break;
        }
      }
      if (compatible) {
        return true;
      }
    }
    return false;
  }
}
