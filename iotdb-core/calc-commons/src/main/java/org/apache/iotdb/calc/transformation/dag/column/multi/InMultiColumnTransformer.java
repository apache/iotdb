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

import javax.annotation.Nullable;

import java.util.List;

public abstract class InMultiColumnTransformer extends MultiColumnTransformer {

  protected InMultiColumnTransformer(List<ColumnTransformer> columnTransformerList) {
    super(BooleanType.BOOLEAN, columnTransformerList);
  }

  @Override
  protected void checkType() {
    // do nothing
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount) {
    doTransform(childrenColumns, builder, positionCount, null);
  }

  @Override
  protected void doTransform(
      List<Column> childrenColumns, ColumnBuilder builder, int positionCount, boolean[] selection) {
    Column input = childrenColumns.get(0);
    for (int i = 0; i < positionCount; i++) {
      if ((selection != null && !selection[i]) || input.isNull(i)) {
        builder.appendNull();
        continue;
      }
      Boolean result = satisfy(childrenColumns, i);
      if (result == null) {
        builder.appendNull();
      } else {
        builder.writeBoolean(result);
      }
    }
  }

  /** A match takes precedence over NULL. Without a match, any NULL candidate makes IN unknown. */
  @Nullable
  protected abstract Boolean satisfy(List<Column> childrenColumns, int index);
}
