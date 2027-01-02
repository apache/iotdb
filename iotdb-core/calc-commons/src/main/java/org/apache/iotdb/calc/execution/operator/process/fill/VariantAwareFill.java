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
 * Routes each block to the VARIANT fill when the physical column's data type is VARIANT (a {@code
 * VariantColumn}, including a RunLengthEncodedColumn wrapping one) and to the fill chosen by the
 * declared type otherwise. The FE refiner replaces a VARIANT column's symbol type with its
 * superType, so the fill is built from that type; a refined column is still a VARIANT column
 * carrying per-row logical types, which the typed fill would materialize away.
 */
public class VariantAwareFill implements IFill {

  private final IFill typedFill;
  private final IFill variantFill;

  public VariantAwareFill(IFill typedFill, IFill variantFill) {
    this.typedFill = typedFill;
    this.variantFill = variantFill;
  }

  @Override
  public Column fill(Column timeColumn, Column valueColumn) {
    return valueColumn.getDataType() == TSDataType.VARIANT
        ? variantFill.fill(timeColumn, valueColumn)
        : typedFill.fill(timeColumn, valueColumn);
  }

  @Override
  public void reset() {
    typedFill.reset();
    variantFill.reset();
  }
}
