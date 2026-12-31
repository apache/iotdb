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
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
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
  private Map<TSDataType, TypeServices.CastInputService> variantCastInputServices;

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

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    if (isVariantColumn(column)) {
      transformVariant(column, columnBuilder, null);
      return;
    }
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (!column.isNull(i)) {
        transform(column, columnBuilder, i);
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    if (isVariantColumn(column)) {
      transformVariant(column, columnBuilder, selection);
      return;
    }
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (selection[i] && !column.isNull(i)) {
        transform(column, columnBuilder, i);
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  private void transformVariant(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if ((selection == null || selection[i]) && !column.isNull(i)) {
        VariantPosition variantPosition = resolveVariantPosition(column, i);
        castVariantValue(variantPosition.column(), columnBuilder, variantPosition.position());
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  /** Whether the column, or the column it wraps, is a {@link VariantColumn}. */
  private static boolean isVariantColumn(Column column) {
    return column.getPositionCount() > 0 && resolveVariantPosition(column, 0) != null;
  }

  private static VariantPosition resolveVariantPosition(Column column, int position) {
    Column source = column;
    int sourcePosition = position;
    while (true) {
      if (source instanceof RunLengthEncodedColumn rle) {
        source = rle.getValue();
        sourcePosition = 0;
      } else if (source instanceof DictionaryColumn dictionary) {
        sourcePosition = dictionary.getId(sourcePosition);
        source = dictionary.getDictionary();
      } else {
        break;
      }
    }
    return source instanceof VariantColumn variant
        ? new VariantPosition(variant, sourcePosition)
        : null;
  }

  private record VariantPosition(VariantColumn column, int position) {}

  /** Casts one VARIANT row from its actual logical type; TRY_CAST overrides to yield NULL. */
  protected void castVariantValue(VariantColumn column, ColumnBuilder columnBuilder, int position) {
    TSDataType actualType = column.getType(position);
    if (actualType == null) {
      columnBuilder.appendNull();
      return;
    }
    if (variantCastInputServices == null) {
      variantCastInputServices = new EnumMap<>(TSDataType.class);
    }
    variantCastInputServices
        .computeIfAbsent(
            actualType, type -> TypeServices.CAST_INPUT_SERVICE.call(Type.fromTsDataType(type)))
        .cast(column, columnBuilder, position, castValueService, zoneId);
  }

  protected boolean tryNumericBatchCast(
      Column column, ColumnBuilder builder, boolean[] selection, boolean tryCast) {
    // A variant column is converted per row from its actual type and never batch-cast. Use the
    // wrapper structure instead of getDataType(), which is unsupported by NullColumn.
    if (numericCastBatch == null || isVariantColumn(column)) {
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
