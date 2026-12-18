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

import java.util.List;

public abstract class InMultiColumnTransformer extends MultiColumnTransformer {

  // Whether the IN list contains a NULL literal, e.g. `x IN (20, NULL)`. Such a member can
  // never match a row, but it makes the whole predicate unknown instead of false for a
  // non-matching row, which is what SQL three-valued logic requires.
  private boolean hasNullLiteral;

  protected InMultiColumnTransformer(List<ColumnTransformer> columnTransformerList) {
    super(BooleanType.BOOLEAN, columnTransformerList);
  }

  public InMultiColumnTransformer withNullLiteral() {
    this.hasNullLiteral = true;
    return this;
  }

  @Override
  protected void checkType() {
    // do nothing
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount) {
    for (int i = 0; i < positionCount; i++) {
      if (!childrenColumns.get(0).isNull(i)) {
        if (satisfy(childrenColumns, i)) {
          builder.writeBoolean(true);
        } else if (hasNullLiteral) {
          builder.appendNull();
        } else {
          builder.writeBoolean(false);
        }
      } else {
        builder.appendNull();
      }
    }
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount, boolean[] selection) {
    for (int i = 0; i < positionCount; i++) {
      if (selection[i] && !childrenColumns.get(0).isNull(i)) {
        if (satisfy(childrenColumns, i)) {
          builder.writeBoolean(true);
        } else if (hasNullLiteral) {
          builder.appendNull();
        } else {
          builder.writeBoolean(false);
        }
      } else {
        builder.appendNull();
      }
    }
  }

  protected abstract boolean satisfy(List<Column> childrenColumns, int index);
}
