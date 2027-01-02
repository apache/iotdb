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

package org.apache.iotdb.calc.execution.operator.process.fill.constant;

import org.apache.iotdb.calc.execution.operator.process.fill.IFill;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.TsPrimitiveType;

/** FILL(VALUE) for an unresolved VARIANT column: the literal is filled with its own type. */
public class VariantConstantFill implements IFill {

  private final TsPrimitiveType value;

  public VariantConstantFill(TsPrimitiveType value) {
    this.value = value;
  }

  @Override
  public Column fill(Column timeColumn, Column valueColumn) {
    int size = valueColumn.getPositionCount();
    if (size == 0 || !valueColumn.mayHaveNull()) {
      return valueColumn;
    }
    if (valueColumn instanceof RunLengthEncodedColumn) {
      VariantColumnBuilder single = new VariantColumnBuilder(null, 1);
      single.writeTsPrimitiveType(value);
      return new RunLengthEncodedColumn(single.build(), size);
    }
    VariantColumnBuilder builder = new VariantColumnBuilder(null, size);
    for (int i = 0; i < size; i++) {
      if (valueColumn.isNull(i)) {
        builder.writeTsPrimitiveType(value);
      } else {
        builder.writeTsPrimitiveType(valueColumn.getTsPrimitiveType(i));
      }
    }
    return builder.build();
  }

  @Override
  public void reset() {
    // do nothing
  }
}
