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
import org.apache.tsfile.write.UnSupportedDataTypeException;

public class BitwiseRightShiftArithmeticColumnTransformer extends AbstractBitwiseColumnTransformer {

  public BitwiseRightShiftArithmeticColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, long rightValue) {
    super(returnType, childColumnTransformer, rightValue);
  }

  @Override
  protected void transform(Column column, ColumnBuilder columnBuilder, int i) {
    Type childType = getChildType();
    switch (childType.getTypeEnum()) {
      case INT32 ->
          columnBuilder.writeInt(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(
                  childType.getInt(column, i), rightValue));
      case INT64 ->
          columnBuilder.writeLong(
              BitwiseUtils.bitwiseRightShiftArithmeticTransform(
                  childType.getLong(column, i), rightValue));
      default ->
          throw new UnSupportedDataTypeException(
                  CalcMessages.UNSUPPORTED_DATA_TYPE + childType.getTypeEnum())
              .setChecked(true);
    }
  }
}
