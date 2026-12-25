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

package org.apache.iotdb.calc.execution.operator.process.fill;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;

/**
 * LINEAR/NEXT fill counterpart of {@link VariantAwareFill}: dispatches on whether the physical
 * column's data type is VARIANT (a {@code VariantColumn}, including a RunLengthEncodedColumn
 * wrapping one) so a refined VARIANT column keeps its per-row logical types.
 */
public class VariantAwareLinearFill implements ILinearFill {

  private final ILinearFill typedFill;
  private final ILinearFill variantFill;

  public VariantAwareLinearFill(ILinearFill typedFill, ILinearFill variantFill) {
    this.typedFill = typedFill;
    this.variantFill = variantFill;
  }

  @Override
  public Column fill(Column timeColumn, Column valueColumn, long currentRowIndex) {
    return valueColumn.getDataType() == TSDataType.VARIANT
        ? variantFill.fill(timeColumn, valueColumn, currentRowIndex)
        : typedFill.fill(timeColumn, valueColumn, currentRowIndex);
  }

  @Override
  public boolean needPrepareForNext(
      long rowIndex, Column valueColumn, int lastRowIndexForNonNullHelperColumn) {
    return valueColumn.getDataType() == TSDataType.VARIANT
        ? variantFill.needPrepareForNext(rowIndex, valueColumn, lastRowIndexForNonNullHelperColumn)
        : typedFill.needPrepareForNext(rowIndex, valueColumn, lastRowIndexForNonNullHelperColumn);
  }

  @Override
  public boolean prepareForNext(
      long startRowIndex, long endRowIndex, Column nextTimeColumn, Column nextValueColumn) {
    return nextValueColumn.getDataType() == TSDataType.VARIANT
        ? variantFill.prepareForNext(startRowIndex, endRowIndex, nextTimeColumn, nextValueColumn)
        : typedFill.prepareForNext(startRowIndex, endRowIndex, nextTimeColumn, nextValueColumn);
  }

  @Override
  public void reset() {
    typedFill.reset();
    variantFill.reset();
  }
}
