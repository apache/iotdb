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
  }

  @Override
  void updateNextValue(Column nextValueColumn, int index) {
    nextValue = nextValueColumn.getTsPrimitiveType(index);
  }

  @Override
  void updateNextValueInCurrentColumn(Column nextValueColumn, int index) {
    nextValueInCurrentColumn = nextValueColumn.getTsPrimitiveType(index);
  }

  @Override
  void updateNextValueInCurrentColumn() {
    nextValueInCurrentColumn = nextValue;
  }

  @Override
  public void reset() {
    super.reset();
    previousValue = null;
    nextValue = null;
    nextValueInCurrentColumn = null;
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
    TypeEnum resultType =
        AdditionResolver.checkConditions(
                List.of(
                    Type.fromTsDataType(previousValue.getDataType()),
                    Type.fromTsDataType(nextValueInCurrentColumn.getDataType())))
            .map(Type::getTypeEnum)
            .orElse(null);
    if (resultType == null) {
      return null;
    }
    return switch (resultType) {
      case INT32 -> {
        int previous = readAsInt(previousValue);
        int next = readAsInt(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsInt((int) (previous + (next - previous) * factor));
      }
      case INT64 -> {
        long previous = readAsLong(previousValue);
        long next = readAsLong(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsLong((long) (previous + (next - previous) * factor));
      }
      case FLOAT -> {
        float previous = readAsFloat(previousValue);
        float next = readAsFloat(nextValueInCurrentColumn);
        yield new TsPrimitiveType.TsFloat((float) (previous + (next - previous) * factor));
      }
      case DOUBLE -> {
        double previous = previousValue.getDouble();
        double next = nextValueInCurrentColumn.getDouble();
        yield new TsPrimitiveType.TsDouble(previous + (next - previous) * factor);
      }
      default -> null;
    };
  }

  private static int readAsInt(TsPrimitiveType value) {
    return switch (value.getDataType()) {
      case INT32 -> value.getInt();
      case INT64 -> (int) value.getLong();
      default -> (int) value.getDouble();
    };
  }

  private static long readAsLong(TsPrimitiveType value) {
    return switch (value.getDataType()) {
      case INT32 -> value.getInt();
      case INT64 -> value.getLong();
      default -> (long) value.getDouble();
    };
  }

  private static float readAsFloat(TsPrimitiveType value) {
    return switch (value.getDataType()) {
      case INT32 -> value.getInt();
      case INT64 -> value.getLong();
      case FLOAT -> value.getFloat();
      default -> (float) value.getDouble();
    };
  }
}
