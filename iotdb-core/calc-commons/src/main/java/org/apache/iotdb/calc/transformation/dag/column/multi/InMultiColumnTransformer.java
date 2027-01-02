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
import org.apache.tsfile.read.common.type.Type;

import java.util.List;
import java.util.Optional;

public abstract class InMultiColumnTransformer extends MultiColumnTransformer {

  private static final Optional<Boolean> MATCH = Optional.of(true);
  private static final Optional<Boolean> NO_MATCH = Optional.of(false);

  protected InMultiColumnTransformer(List<ColumnTransformer> columnTransformerList) {
    super(BooleanType.BOOLEAN, columnTransformerList);
  }

  @Override
  protected void checkType() {
    // do nothing
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount) {
    doTransform(childrenColumns, builder, positionCount, null);
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount, boolean[] selection) {
    Column input = childrenColumns.get(0);
    for (int i = 0; i < positionCount; i++) {
      if ((selection != null && !selection[i]) || input.isNull(i)) {
        builder.appendNull();
        continue;
      }
      Optional<Boolean> result = satisfy(childrenColumns, i);
      if (result.isEmpty()) {
        builder.appendNull();
      } else {
        builder.writeBoolean(result.get());
      }
    }
  }

  /** A match takes precedence over NULL. Without a match, any NULL candidate makes IN unknown. */
  protected final Optional<Boolean> satisfy(List<Column> childrenColumns, int index) {
    Column input = childrenColumns.get(0);
    if (matchesConstant(input, index)) {
      return MATCH;
    }

    boolean hasNull = false;
    for (int i = 1, size = childrenColumns.size(); i < size; i++) {
      Column candidate = childrenColumns.get(i);
      if (candidate.isNull(index)) {
        hasNull = true;
      } else if (matchesCandidate(
          input, columnTransformerList.get(i).getType(), candidate, index)) {
        return MATCH;
      }
    }
    return hasNull ? Optional.empty() : NO_MATCH;
  }

  protected abstract boolean matchesConstant(Column input, int index);

  protected abstract boolean matchesCandidate(
      Column input, Type candidateType, Column candidate, int index);

  /**
   * Compares an INT32 or INT64 input with a numeric candidate of any type. The candidate is never
   * converted to the input type, because narrowing, truncating or saturating it could produce a
   * false match.
   */
  protected static boolean matchesExactly(
      long input, Type candidateType, Column candidate, int index) {
    return switch (candidateType.getTypeEnum()) {
      case FLOAT, DOUBLE -> matchesExactly(input, candidateType.getDouble(candidate, index));
      default -> input == candidateType.getLong(candidate, index);
    };
  }

  private static boolean matchesExactly(long input, double candidate) {
    // 2^63 is out of range for a long, but (long) saturates it to Long.MAX_VALUE, which is rounded
    // back to 2^63. The last check also rejects NaN and fractional candidates.
    return candidate < 0x1p63 && input == (long) candidate && (double) input == candidate;
  }
}
