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

package org.apache.iotdb.calc.execution.operator.process.fill.linear;

import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.commons.queryengine.plan.relational.function.arithmetic.AdditionResolver;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeEnum;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.util.List;
import java.util.Optional;

/**
 * LINEAR fill for an unresolved VARIANT column. A gap is interpolated between its closest non-null
 * values only when both are numeric: the interpolated value takes the widening result type of the
 * two values (the same rules as arithmetic operators), otherwise the gap stays null.
 */
public class VariantLinearFill extends LinearFill {

  private TsPrimitiveType previousValue;
  private TsPrimitiveType nextValue;
  private TsPrimitiveType nextValueInCurrentColumn;

  // The widened result type and the widening readers are resolved once when a bounding value
  // changes, instead of re-resolving the pair on every interpolated row.
  private boolean wideningDirty = true;
  private TypeEnum widenedType;
  private TypeServices.NumericPrimitiveReader previousReader;
  private TypeServices.NumericPrimitiveReader nextReader;

  @Override
  void fillValue(Column column, int index, Object array) {
    ((TsPrimitiveType[]) array)[index] = column.getTsPrimitiveType(index);
  }

  @Override
  void fillValue(Object array, int index, double factor) {
    // a null entry means the bounding values are not numeric, so the row is not interpolated
    ((TsPrimitiveType[]) array)[index] = interpolate(factor);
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
  Column createFilledValueColumn(double[] factors, Optional<boolean[]> valueIsNull) {
    int size = factors.length;
    boolean[] isNull = valueIsNull.orElse(null);
    VariantColumnBuilder builder = new VariantColumnBuilder(null, size);
    for (int i = 0; i < size; i++) {
      if (isNull != null && isNull[i]) {
        builder.appendNull();
      } else {
        writeInterpolated(builder, factors[i]);
      }
    }
    return builder.build();
  }

  @Override
  Column createFilledValueColumn(Object array, boolean[] isNull, boolean hasNullValue, int size) {
    TsPrimitiveType[] values = (TsPrimitiveType[]) array;
    VariantColumnBuilder builder = new VariantColumnBuilder(null, size);
    for (int i = 0; i < size; i++) {
      if (isNull[i] || values[i] == null) {
        builder.appendNull();
      } else {
        builder.writeTsPrimitiveType(values[i]);
      }
    }
    return builder.build();
  }

  @Override
  void updatePreviousValue(Column column, int index) {
    previousValue = column.getTsPrimitiveType(index);
    wideningDirty = true;
  }

  @Override
  void updateNextValue(Column nextValueColumn, int index) {
    nextValue = nextValueColumn.getTsPrimitiveType(index);
  }

  @Override
  void updateNextValueInCurrentColumn(Column nextValueColumn, int index) {
    nextValueInCurrentColumn = nextValueColumn.getTsPrimitiveType(index);
    wideningDirty = true;
  }

  @Override
  void updateNextValueInCurrentColumn() {
    nextValueInCurrentColumn = nextValue;
    wideningDirty = true;
  }

  @Override
  public void reset() {
    super.reset();
    previousValue = null;
    nextValue = null;
    nextValueInCurrentColumn = null;
    wideningDirty = true;
    widenedType = null;
    previousReader = null;
    nextReader = null;
  }

  private void writeInterpolated(VariantColumnBuilder builder, double factor) {
    TsPrimitiveType interpolated = interpolate(factor);
    if (interpolated == null) {
      builder.appendNull();
    } else {
      builder.writeTsPrimitiveType(interpolated);
    }
  }

  /**
   * Interpolates the gap between the previous and the next non-null value. Both values must be
   * numeric; the result takes the width-widened type (the arithmetic operator rules), so e.g. INT32
   * and INT64 interpolate to INT64. Each result type evaluates the same formula as its typed {@code
   * *LinearFill} with the operands read as that type. Returns null when the pair is not numeric.
   */
  private TsPrimitiveType interpolate(double factor) {
    if (wideningDirty) {
      resolveWidening();
    }
    if (widenedType == null) {
      return null;
    }
    return switch (widenedType) {
      case INT32 -> {
        int previous = previousReader.toInt(previousValue);
        int next = nextReader.toInt(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsInt((int) (previous + (next - previous) * factor));
      }
      case INT64 -> {
        long previous = previousReader.toLong(previousValue);
        long next = nextReader.toLong(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsLong((long) (previous + (next - previous) * factor));
      }
      case FLOAT -> {
        float previous = previousReader.toFloat(previousValue);
        float next = nextReader.toFloat(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsFloat((float) (previous + (next - previous) * factor));
      }
      case DOUBLE -> {
        double previous = previousReader.toDouble(previousValue);
        double next = nextReader.toDouble(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsDouble(previous + (next - previous) * factor);
      }
      default -> null;
    };
  }

  /** Resolves the widened result type and the bound readers once when a bound changes. */
  private void resolveWidening() {
    wideningDirty = false;
    widenedType = null;
    previousReader = null;
    nextReader = null;
    if (previousValue == null || nextValueInCurrentColumn == null) {
      return;
    }
    Type previousType = Type.fromTsDataType(previousValue.getDataType());
    Type nextType = Type.fromTsDataType(nextValueInCurrentColumn.getDataType());
    TypeEnum resultType =
        AdditionResolver.checkConditions(List.of(previousType, nextType))
            .map(Type::getTypeEnum)
            .orElse(null);
    if (resultType == null) {
      return;
    }
    switch (resultType) {
      case INT32, INT64, FLOAT, DOUBLE -> {
        previousReader = TypeServices.NUMERIC_PRIMITIVE_READER_SERVICE.call(previousType);
        nextReader = TypeServices.NUMERIC_PRIMITIVE_READER_SERVICE.call(nextType);
        widenedType = resultType;
      }
      default -> {
        // only numeric pairs are interpolated (DATE/TIMESTAMP pairs stay null)
      }
    }
  }
}
