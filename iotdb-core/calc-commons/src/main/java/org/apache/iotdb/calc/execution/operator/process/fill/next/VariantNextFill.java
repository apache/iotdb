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

package org.apache.iotdb.calc.execution.operator.process.fill.next;

import org.apache.iotdb.calc.execution.operator.process.fill.IFillFilter;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.TsPrimitiveType;

/**
 * FILL(NEXT) for an unresolved VARIANT column: the next non-null row-level value is kept with its
 * own logical type and written back unchanged.
 */
public class VariantNextFill extends NextFill {

  private TsPrimitiveType nextValue;
  private TsPrimitiveType nextValueInCurrentColumn;

  public VariantNextFill(IFillFilter filter) {
    super(filter);
  }

  @Override
  void fillValue(Column column, int index, Object array) {
    ((TsPrimitiveType[]) array)[index] = column.getTsPrimitiveType(index);
  }

  @Override
  void fillNextValueInCurrentColumn(Object array, int index) {
    ((TsPrimitiveType[]) array)[index] = nextValueInCurrentColumn;
  }

  @Override
  Object createValueArray(int size) {
    return new TsPrimitiveType[size];
  }

  @Override
  Column createNullValueColumn() {
    return VariantColumnBuilder.NULL_VALUE_BLOCK;
  }

  @Override
  Column createRunLengthEncodedFilledValueColumn(int size) {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeTsPrimitiveType(nextValueInCurrentColumn);
    return new RunLengthEncodedColumn(builder.build(), size);
  }

  @Override
  Column createFilledValueColumn(Object array, boolean[] isNull, boolean hasNullValue, int size) {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, size);
    TsPrimitiveType[] values = (TsPrimitiveType[]) array;
    for (int i = 0; i < size; i++) {
      if (values[i] == null) {
        builder.appendNull();
      } else {
        builder.writeTsPrimitiveType(values[i]);
      }
    }
    return builder.build();
  }

  @Override
  void updateNextValue(Column nextValueColumn, int index) {
    this.nextValue = nextValueColumn.getTsPrimitiveType(index);
  }

  @Override
  void updateNextValueInCurrentColumn(Column nextValueColumn, int index) {
    this.nextValueInCurrentColumn = nextValueColumn.getTsPrimitiveType(index);
  }

  @Override
  void updateNextValueInCurrentColumn() {
    this.nextValueInCurrentColumn = this.nextValue;
  }
}
