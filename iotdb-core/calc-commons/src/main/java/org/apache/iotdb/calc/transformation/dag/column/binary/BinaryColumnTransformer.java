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

package org.apache.iotdb.calc.transformation.dag.column.binary;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.DeclaredTypeVariantColumn;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;

public abstract class BinaryColumnTransformer extends ColumnTransformer {

  protected final ColumnTransformer leftTransformer;

  protected final ColumnTransformer rightTransformer;

  /** Declared data types of the children, used to adapt their VariantColumns before transform. */
  private final TSDataType leftDataType;

  private final TSDataType rightDataType;

  protected BinaryColumnTransformer(
      Type returnType, ColumnTransformer leftTransformer, ColumnTransformer rightTransformer) {
    super(returnType);
    this.leftTransformer = leftTransformer;
    this.rightTransformer = rightTransformer;
    this.leftDataType = InternalTypeManager.getTSDataType(leftTransformer.getType());
    this.rightDataType = InternalTypeManager.getTSDataType(rightTransformer.getType());
    checkType();
  }

  @Override
  public void evaluate() {
    leftTransformer.tryEvaluate();
    rightTransformer.tryEvaluate();
    // attention: get positionCount before calling getColumn
    int positionCount = leftTransformer.getColumnCachePositionCount();
    Column leftColumn = DeclaredTypeVariantColumn.adapt(leftTransformer.getColumn(), leftDataType);
    Column rightColumn =
        DeclaredTypeVariantColumn.adapt(rightTransformer.getColumn(), rightDataType);

    ColumnBuilder builder = returnType.createColumnBuilder(positionCount);
    doTransform(leftColumn, rightColumn, builder, positionCount);
    initializeColumnCache(builder.build());
  }

  @Override
  public void evaluateWithSelection(boolean[] selection) {
    leftTransformer.evaluateWithSelection(selection);
    // attention: get positionCount before calling getColumn
    int positionCount = leftTransformer.getColumnCachePositionCount();
    Column leftColumn = DeclaredTypeVariantColumn.adapt(leftTransformer.getColumn(), leftDataType);
    // When the rightTransformer has the same constant as the leftTransformer, the leftTransformer's
    // cache will be cleared, so need to getColumn before evaluate rightTransformer.
    rightTransformer.evaluateWithSelection(selection);
    Column rightColumn =
        DeclaredTypeVariantColumn.adapt(rightTransformer.getColumn(), rightDataType);

    ColumnBuilder builder = returnType.createColumnBuilder(positionCount);
    doTransform(leftColumn, rightColumn, builder, positionCount, selection);
    initializeColumnCache(builder.build());
    this.leftTransformer.clearCache();
    this.rightTransformer.clearCache();
  }

  protected abstract void doTransform(
      Column leftColumn, Column rightColumn, ColumnBuilder builder, int positionCount);

  protected abstract void doTransform(
      Column leftColumn,
      Column rightColumn,
      ColumnBuilder builder,
      int positionCount,
      boolean[] selection);

  public ColumnTransformer getLeftTransformer() {
    return leftTransformer;
  }

  public ColumnTransformer getRightTransformer() {
    return rightTransformer;
  }

  @Override
  public void clearCache() {
    super.clearCache();
    this.leftTransformer.clearCache();
    this.rightTransformer.clearCache();
  }

  @Override
  public void close() {
    super.close();
    this.leftTransformer.close();
    this.rightTransformer.close();
  }
}
