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

package org.apache.iotdb.calc.transformation.dag.column.unary.scalar;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.util.BitwiseUtils;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeEnum;

public class BitwiseRightShiftArithmeticColumnTransformer extends AbstractBitwiseColumnTransformer {

  private final TypeEnum childEnum;

  public BitwiseRightShiftArithmeticColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, long rightValue) {
    super(returnType, childColumnTransformer, rightValue);
    this.childEnum = getChildType().getTypeEnum();
  }

  @Override
  protected void transform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    if (childEnum == TypeEnum.INT32) {
      transformInt(column, columnBuilder, selection);
    } else {
      transformLong(column, columnBuilder, selection);
    }
  }

  private void transformInt(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    if (selection == null) {
      for (int i = 0, n = column.getPositionCount(); i < n; i++) {
        if (!column.isNull(i)) {
          columnBuilder.writeInt(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(column.getInt(i), rightValue));
        } else {
          columnBuilder.appendNull();
        }
      }
    } else {
      for (int i = 0, n = column.getPositionCount(); i < n; i++) {
        if (selection[i] && !column.isNull(i)) {
          columnBuilder.writeInt(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(column.getInt(i), rightValue));
        } else {
          columnBuilder.appendNull();
        }
      }
    }
  }

  private void transformLong(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    if (selection == null) {
      for (int i = 0, n = column.getPositionCount(); i < n; i++) {
        if (!column.isNull(i)) {
          columnBuilder.writeLong(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(column.getLong(i), rightValue));
        } else {
          columnBuilder.appendNull();
        }
      }
    } else {
      for (int i = 0, n = column.getPositionCount(); i < n; i++) {
        if (selection[i] && !column.isNull(i)) {
          columnBuilder.writeLong(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(column.getLong(i), rightValue));
        } else {
          columnBuilder.appendNull();
        }
      }
    }
  }
}
