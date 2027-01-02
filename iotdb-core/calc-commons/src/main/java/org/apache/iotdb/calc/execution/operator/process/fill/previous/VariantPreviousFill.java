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

package org.apache.iotdb.calc.execution.operator.process.fill.previous;

import org.apache.iotdb.calc.execution.operator.process.fill.IFill;
import org.apache.iotdb.calc.execution.operator.process.fill.IFillFilter;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.TsPrimitiveType;

/**
 * FILL(PREVIOUS) for an unresolved VARIANT column: the previous non-null row-level value is kept
 * with its own logical type and written back unchanged.
 */
public class VariantPreviousFill implements IFill {

  private final IFillFilter filter;

  // previous value with its original logical type
  private TsPrimitiveType value;
  // previous time
  private long previousTime;
  // whether previous value is null
  private boolean previousIsNull = true;

  public VariantPreviousFill(IFillFilter filter) {
    this.filter = filter;
  }

  @Override
  public Column fill(Column timeColumn, Column valueColumn) {
    int size = valueColumn.getPositionCount();
    if (size == 0) {
      return valueColumn;
    }
    // no null value: record the last non-null value and return the column itself
    if (!valueColumn.mayHaveNull()) {
      if (filter == null || !timeColumn.mayHaveNull()) {
        previousIsNull = false;
        previousTime = timeColumn.getLong(size - 1);
        value = valueColumn.getTsPrimitiveType(size - 1);
      } else {
        for (int i = size - 1; i >= 0; i--) {
          if (!timeColumn.isNull(i)) {
            previousIsNull = false;
            previousTime = timeColumn.getLong(i);
            value = valueColumn.getTsPrimitiveType(i);
            break;
          }
        }
      }
      return valueColumn;
    }
    // all values are null: a RunLengthEncodedColumn wrapping a single null row
    if (valueColumn instanceof RunLengthEncodedColumn) {
      if (previousIsNull) {
        return new RunLengthEncodedColumn(VariantColumnBuilder.NULL_VALUE_BLOCK, size);
      }
      if (filter == null
          || (!timeColumn.mayHaveNull()
              && filter.needFill(timeColumn.getLong(size - 1), previousTime))) {
        return new RunLengthEncodedColumn(singleValueColumn(value), size);
      }
    }

    VariantColumnBuilder builder = new VariantColumnBuilder(null, size);
    for (int i = 0; i < size; i++) {
      boolean timeColumnIsNull = filter != null && timeColumn.isNull(i);
      if (valueColumn.isNull(i)) {
        if (previousIsNull
            || timeColumnIsNull
            || (filter != null && !filter.needFill(timeColumn.getLong(i), previousTime))) {
          builder.appendNull();
        } else {
          builder.writeTsPrimitiveType(value);
        }
      } else {
        TsPrimitiveType current = valueColumn.getTsPrimitiveType(i);
        builder.writeTsPrimitiveType(current);
        if (!timeColumnIsNull) {
          previousTime = timeColumn.getLong(i);
          value = current;
          previousIsNull = false;
        }
      }
    }
    return builder.build();
  }

  @Override
  public void reset() {
    previousIsNull = true;
    value = null;
  }

  private static Column singleValueColumn(TsPrimitiveType value) {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeTsPrimitiveType(value);
    return builder.build();
  }
}
