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

package org.apache.iotdb.calc.transformation.dag.column.ternary;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

public abstract class TernaryColumnTransformer extends ColumnTransformer {

  protected ColumnTransformer firstColumnTransformer;

  protected ColumnTransformer secondColumnTransformer;

  protected ColumnTransformer thirdColumnTransformer;

  protected TernaryColumnTransformer(
      Type returnType,
      ColumnTransformer firstColumnTransformer,
      ColumnTransformer secondColumnTransformer,
      ColumnTransformer thirdColumnTransformer) {
    super(returnType);
    this.firstColumnTransformer = firstColumnTransformer;
    this.secondColumnTransformer = secondColumnTransformer;
    this.thirdColumnTransformer = thirdColumnTransformer;
    checkType();
  }

  @Override
  public void evaluate() {
    firstColumnTransformer.tryEvaluate();
    secondColumnTransformer.tryEvaluate();
    thirdColumnTransformer.tryEvaluate();
    int positionCount = firstColumnTransformer.getColumnCachePositionCount();
    Column firstColumn = firstColumnTransformer.getColumn();
    Column secondColumn = secondColumnTransformer.getColumn();
    Column thirdColumn = thirdColumnTransformer.getColumn();
    ColumnBuilder columnBuilder = returnType.createColumnBuilder(positionCount);
    doTransform(firstColumn, secondColumn, thirdColumn, columnBuilder, positionCount);
    initializeColumnCache(columnBuilder.build());
  }

  @Override
  public void evaluateWithSelection(boolean[] selection) {
    firstColumnTransformer.evaluateWithSelection(selection);
    secondColumnTransformer.evaluateWithSelection(selection);
    thirdColumnTransformer.evaluateWithSelection(selection);
    int positionCount = firstColumnTransformer.getColumnCachePositionCount();
    Column firstColumn = firstColumnTransformer.getColumn();
    Column secondColumn = secondColumnTransformer.getColumn();
    Column thirdColumn = thirdColumnTransformer.getColumn();
    ColumnBuilder columnBuilder = returnType.createColumnBuilder(positionCount);
    doTransform(firstColumn, secondColumn, thirdColumn, columnBuilder, positionCount, selection);
    initializeColumnCache(columnBuilder.build());
    firstColumnTransformer.clearCache();
    secondColumnTransformer.clearCache();
    thirdColumnTransformer.clearCache();
  }

  protected abstract void doTransform(
      Column firstColumn,
      Column secondColumn,
      Column thirdColumn,
      ColumnBuilder builder,
      int positionCount);

  protected abstract void doTransform(
      Column firstColumn,
      Column secondColumn,
      Column thirdColumn,
      ColumnBuilder builder,
      int positionCount,
      boolean[] selection);

  /**
   * Rejects a child whose declared type is still the VARIANT placeholder (unresolved superType).
   * Subclasses overriding this must call {@code super.checkType()} first.
   */
  @Override
  protected void checkType() {
    checkChildType(firstColumnTransformer.getType());
    checkChildType(secondColumnTransformer.getType());
    checkChildType(thirdColumnTransformer.getType());
  }

  public ColumnTransformer getFirstColumnTransformer() {
    return firstColumnTransformer;
  }

  public ColumnTransformer getSecondColumnTransformer() {
    return secondColumnTransformer;
  }

  public ColumnTransformer getThirdColumnTransformer() {
    return thirdColumnTransformer;
  }

  @Override
  public void clearCache() {
    super.clearCache();
    firstColumnTransformer.clearCache();
    secondColumnTransformer.clearCache();
    thirdColumnTransformer.clearCache();
  }

  @Override
  public void close() {
    super.close();
    firstColumnTransformer.close();
    secondColumnTransformer.close();
    thirdColumnTransformer.close();
  }
}
