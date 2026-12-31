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
import org.apache.iotdb.calc.transformation.dag.column.unary.UnaryColumnTransformer;
import org.apache.iotdb.calc.utils.TypeServices;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

import java.util.function.DoubleUnaryOperator;

/** A double math function (sin, cos, ln, ...) applied through the per-block numeric dispatch. */
public abstract class AbstractDoubleMathColumnTransformer extends UnaryColumnTransformer {

  private final TypeServices.UnaryNumericBatch batch;

  protected AbstractDoubleMathColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, DoubleUnaryOperator function) {
    super(returnType, childColumnTransformer);
    this.batch =
        TypeServices.DOUBLE_FUNCTION_TRANSFORMER_SERVICE.call(getChildType()).create(function);
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    batch.transform(column, columnBuilder, null);
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    batch.transform(column, columnBuilder, selection);
  }
}
