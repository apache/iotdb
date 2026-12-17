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
import org.apache.iotdb.calc.transformation.dag.udf.UDTFExecutor;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

import java.util.function.Consumer;

public class MappableUDFColumnTransformer extends ColumnTransformer {

  private final ColumnTransformer[] inputColumnTransformers;

  private final UDTFExecutor executor;

  public MappableUDFColumnTransformer(
      Type returnType, ColumnTransformer[] inputColumnTransformers, UDTFExecutor executor) {
    super(returnType);
    this.inputColumnTransformers = inputColumnTransformers;
    this.executor = executor;
  }

  @Override
  public void evaluate() {
    // Retain each column before a later argument can clear its shared input's cache.
    Column[] columns = new Column[inputColumnTransformers.length];
    for (int i = 0; i < columns.length; i++) {
      ColumnTransformer input = inputColumnTransformers[i];
      input.tryEvaluate();
      columns[i] = input.getColumn();
    }
    doTransform(columns);
  }

  @Override
  public void evaluateWithSelection(boolean[] selection) {
    Column[] columns = new Column[inputColumnTransformers.length];
    for (int i = 0; i < columns.length; i++) {
      ColumnTransformer input = inputColumnTransformers[i];
      input.evaluateWithSelection(selection);
      columns[i] = input.getColumn();
    }
    doTransform(columns);
    // clear cache
    for (ColumnTransformer inputColumnTransformer : inputColumnTransformers) {
      inputColumnTransformer.clearCache();
    }
  }

  private void doTransform(Column[] columns) {
    ColumnBuilder builder = returnType.createColumnBuilder(columns[0].getPositionCount());
    executor.execute(columns, builder);
    initializeColumnCache(builder.build());
  }

  @Override
  protected void checkType() {
    // do nothing
  }

  public ColumnTransformer[] getInputColumnTransformers() {
    return inputColumnTransformers;
  }

  @Override
  public void close() {
    super.close();
    for (ColumnTransformer inputColumnTransformer : inputColumnTransformers) {
      inputColumnTransformer.close();
    }
    // finalize executor
    executor.beforeDestroy();
  }

  @Override
  public void clearCache() {
    super.clearCache();
    for (ColumnTransformer columnTransformer : inputColumnTransformers) {
      columnTransformer.clearCache();
    }
  }

  @Override
  protected void forEachChild(Consumer<ColumnTransformer> action) {
    for (ColumnTransformer columnTransformer : inputColumnTransformers) {
      action.accept(columnTransformer);
    }
  }
}
