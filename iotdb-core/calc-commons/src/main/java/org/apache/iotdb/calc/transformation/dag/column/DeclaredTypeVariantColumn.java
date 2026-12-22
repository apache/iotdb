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

package org.apache.iotdb.calc.transformation.dag.column;

import org.apache.iotdb.calc.i18n.CalcMessages;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.write.UnSupportedDataTypeException;

/**
 * A {@link VariantColumn} view that reports the declared type refined from the column superType.
 * Consumers that dispatch on {@code column.getDataType()} — the scalar column transformers — then
 * read the column as if it were a plain column of the superType, through {@link VariantColumn}'s
 * widening getters. The view is only created for execution expressions; raw VARIANT columns still
 * leave the scan unchanged.
 */
public class DeclaredTypeVariantColumn extends VariantColumn {

  private final TSDataType declaredType;

  private DeclaredTypeVariantColumn(VariantColumn column, TSDataType declaredType) {
    super(column);
    this.declaredType = declaredType;
  }

  @Override
  public TSDataType getDataType() {
    return declaredType;
  }

  @Override
  public Column convertTo(TSDataType type) {
    return type == declaredType ? this : super.convertTo(type);
  }

  /**
   * Adapts {@code column} to the declared type of the expression consuming it. A VARIANT column
   * whose symbol still carries the VARIANT placeholder has an unresolved superType and cannot be
   * read at execution.
   */
  public static Column adapt(Column column, TSDataType declaredType) {
    if (column.getDataType() != TSDataType.VARIANT) {
      return column;
    }
    if (column instanceof RunLengthEncodedColumn rle) {
      return new RunLengthEncodedColumn(
          adaptVariant((VariantColumn) rle.getValue(), declaredType), rle.getPositionCount());
    }
    return adaptVariant((VariantColumn) column, declaredType);
  }

  private static Column adaptVariant(VariantColumn column, TSDataType declaredType) {
    if (declaredType == null || declaredType == TSDataType.VARIANT) {
      throw new UnSupportedDataTypeException(CalcMessages.UNSUPPORTED_DATA_TYPE + declaredType);
    }
    return new DeclaredTypeVariantColumn(column, declaredType);
  }
}
