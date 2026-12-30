/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.iotdb.calc.utils.TypeServices;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.type.Type;

import java.time.ZoneId;
import java.util.EnumMap;
import java.util.Map;

public abstract class AbstractCastFunctionColumnTransformer extends UnaryColumnTransformer {

  private final ZoneId zoneId;
  private final TypeServices.NumericCastBatch numericCastBatch;
  private final TypeServices.CastInputService castInputService;
  private final TypeServices.CastValueService castValueService;
  // Cast inputs keyed by the row's actual logical type when the source is a VARIANT column.
  private final Map<TSDataType, TypeServices.CastInputService> variantCastInputServices =
      new EnumMap<>(TSDataType.class);

  protected AbstractCastFunctionColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, ZoneId zoneId) {
    super(returnType, childColumnTransformer);
    this.zoneId = zoneId;
    this.numericCastBatch =
        TypeServices.NUMERIC_CAST_BATCH_SERVICE
            .call(childColumnTransformer.getType())
            .call(returnType);
    this.castInputService = TypeServices.CAST_INPUT_SERVICE.call(childColumnTransformer.getType());
    this.castValueService = TypeServices.CAST_VALUE_SERVICE.call(returnType);
  }

  /**
   * CAST reads a VARIANT column row by row through each value's actual type, so it must accept a
   * child whose declared type is still the VARIANT placeholder (unresolved superType).
   */
  @Override
  protected void checkType() {
    // do nothing
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    doTransform(column, columnBuilder, null);
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    // A variant column may also be wrapped by an RLE column (e.g. an all-null block or a single
    // repeated value); the row-level logical type always comes from the wrapped VariantColumn.
    VariantColumn variantColumn = unwrapVariantColumn(column);
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if ((selection == null || selection[i]) && !column.isNull(i)) {
        if (variantColumn == null) {
          transform(column, columnBuilder, i);
        } else {
          // the RLE wrapper repeats the wrapped column's single position
          castVariantValue(variantColumn, columnBuilder, variantColumn == column ? i : 0);
        }
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  /**
   * Returns the VariantColumn carrying the row-level logical types, unwrapping an RLE wrapper, or
   * null when the column is not a variant column.
   */
  private static VariantColumn unwrapVariantColumn(Column column) {
    if (column.getDataType() != TSDataType.VARIANT) {
      return null;
    }
    Column source = column;
    while (source instanceof RunLengthEncodedColumn rle) {
      source = rle.getValue();
    }
    return source instanceof VariantColumn variant ? variant : null;
  }

  /** Casts one VARIANT row from its actual logical type; TRY_CAST overrides to yield NULL. */
  protected void castVariantValue(VariantColumn column, ColumnBuilder columnBuilder, int position) {
    TSDataType actualType = column.getType(position);
    if (actualType == null) {
      columnBuilder.appendNull();
      return;
    }
    variantCastInputServices
        .computeIfAbsent(
            actualType, type -> TypeServices.CAST_INPUT_SERVICE.call(Type.fromTsDataType(type)))
        .cast(column, columnBuilder, position, castValueService, zoneId);
  }

  protected boolean tryNumericBatchCast(
      Column column, ColumnBuilder builder, boolean[] selection, boolean tryCast) {
    // A variant column (also wrapped by an RLE column) is converted per row from its actual type
    // and never batch-cast.
    if (numericCastBatch == null || column.getDataType() == TSDataType.VARIANT) {
      return false;
    }
    numericCastBatch.cast(column, builder, selection, tryCast);
    return true;
  }

  protected abstract void transform(Column column, ColumnBuilder columnBuilder, int i);

  protected void castSourceValue(Column column, ColumnBuilder columnBuilder, int position) {
    castInputService.cast(column, columnBuilder, position, castValueService, zoneId);
  }
}
