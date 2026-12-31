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

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.util.BitwiseUtils;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeEnum;
import org.apache.tsfile.write.UnSupportedDataTypeException;

public class BitwiseRightShiftArithmetic2ColumnTransformer
    extends AbstractBitwise2ColumnTransformer {

  public BitwiseRightShiftArithmetic2ColumnTransformer(
      Type returnType, ColumnTransformer leftTransformer, ColumnTransformer rightTransformer) {
    super(returnType, leftTransformer, rightTransformer);
  }

  @Override
  protected void transform(
      Column leftColumn, Column rightColumn, ColumnBuilder columnBuilder, int i) {
    Type leftType = getLeftTransformer().getType();
    Type rightType = getRightTransformer().getType();
    TypeEnum leftEnum = leftType.getTypeEnum();
    TypeEnum rightEnum = rightType.getTypeEnum();
    if ((leftEnum != TypeEnum.INT32 && leftEnum != TypeEnum.INT64)
        || (rightEnum != TypeEnum.INT32 && rightEnum != TypeEnum.INT64)) {
      throw new UnSupportedDataTypeException(
              CalcMessages.UNSUPPORTED_DATA_TYPE + leftEnum + " / " + rightEnum)
          .setChecked(true);
    }
    if (leftEnum == TypeEnum.INT32) {
      int leftValue = leftType.getInt(leftColumn, i);
      if (rightEnum == TypeEnum.INT32) {
        int rightValue = rightType.getInt(rightColumn, i);
        columnBuilder.writeInt(
            BitwiseUtils.bitwiseRightShiftArithmeticTransform(leftValue, rightValue));
      } else if (rightEnum == TypeEnum.INT64) {
        long rightValue = rightType.getLong(rightColumn, i);
        columnBuilder.writeInt(
            BitwiseUtils.bitwiseRightShiftArithmeticTransform(leftValue, rightValue));
      }
    } else if (leftEnum == TypeEnum.INT64) {
      long leftValue = leftType.getLong(leftColumn, i);
      if (rightEnum == TypeEnum.INT32) {
        int rightValue = rightType.getInt(rightColumn, i);
        columnBuilder.writeLong(
            BitwiseUtils.bitwiseRightShiftArithmeticTransform(leftValue, rightValue));
      } else if (rightEnum == TypeEnum.INT64) {
        long rightValue = rightType.getLong(rightColumn, i);
        columnBuilder.writeLong(
            BitwiseUtils.bitwiseRightShiftArithmeticTransform(leftValue, rightValue));
      }
    }
  }
}
