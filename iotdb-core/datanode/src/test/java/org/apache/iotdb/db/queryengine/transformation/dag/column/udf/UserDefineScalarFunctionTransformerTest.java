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

package org.apache.iotdb.db.queryengine.transformation.dag.column.udf;

import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.udf.UserDefineScalarFunctionTransformer;
import org.apache.iotdb.db.queryengine.udf.IoTDBLocalImpl;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.relational.ScalarFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class UserDefineScalarFunctionTransformerTest {
  @Test
  public void testEvaluatesOnlySelectedRows() throws Exception {
    IdentityColumnTransformer input = new IdentityColumnTransformer(INT32, 0);
    input.initFromTsBlock(
        new TsBlock(
            new TimeColumn(4, new long[4]),
            new IntColumn(4, Optional.empty(), new int[] {10, 20, 30, 40})));
    input.addReferenceCount();
    ColumnTransformerBuilder.Context context = mock(ColumnTransformerBuilder.Context.class);
    when(context.getIoTDBLocalFactory()).thenReturn(IoTDBLocalImpl.FACTORY);
    when(context.getFragmentInstanceId()).thenReturn("fragment");
    when(context.getOuterGlobalQueryId()).thenReturn("selection");
    when(context.getOuterQueryDeadlineMs()).thenReturn(Long.MAX_VALUE);
    ScalarFunction function = mock(ScalarFunction.class);
    when(function.evaluate(any(Record.class), any(IoTDBLocal.class)))
        .thenAnswer(call -> call.<Record>getArgument(0).getInt(0) + 1);

    UserDefineScalarFunctionTransformer transformer =
        new UserDefineScalarFunctionTransformer(
            INT32,
            function,
            List.of(input),
            new FunctionArguments(List.of(Type.INT32), Map.of()),
            context);
    transformer.addReferenceCount();
    try {
      transformer.evaluateWithSelection(new boolean[] {false, true, false, true});
      Column result = transformer.getColumn();
      assertEquals(4, result.getPositionCount());
      assertTrue(result.isNull(0));
      assertEquals(21, result.getInt(1));
      assertTrue(result.isNull(2));
      assertEquals(41, result.getInt(3));
      verify(function, times(2)).evaluate(any(Record.class), any(IoTDBLocal.class));
    } finally {
      transformer.close();
    }
  }

  private static ColumnTransformerBuilder.Context mockContext() {
    ColumnTransformerBuilder.Context context = mock(ColumnTransformerBuilder.Context.class);
    when(context.getIoTDBLocalFactory()).thenReturn(IoTDBLocalImpl.FACTORY);
    when(context.getFragmentInstanceId()).thenReturn("fragment");
    when(context.getOuterGlobalQueryId()).thenReturn("variant");
    when(context.getOuterQueryDeadlineMs()).thenReturn(Long.MAX_VALUE);
    return context;
  }

  @Test
  public void testVariantReturningUdfPassesThroughInput() throws Exception {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(42);
    builder.writeBinary(TSDataType.TEXT, new Binary("RUN", StandardCharsets.UTF_8));
    builder.appendNull();
    IdentityColumnTransformer input = new IdentityColumnTransformer(VARIANT, 0);
    input.initFromTsBlock(new TsBlock(new TimeColumn(3, new long[3]), builder.build()));
    input.addReferenceCount();
    ScalarFunction function = mock(ScalarFunction.class);
    when(function.evaluate(any(Record.class), any(IoTDBLocal.class)))
        .thenAnswer(call -> call.<Record>getArgument(0).getVariant(0));

    UserDefineScalarFunctionTransformer transformer =
        new UserDefineScalarFunctionTransformer(
            VARIANT,
            function,
            List.of(input),
            new FunctionArguments(List.of(Type.VARIANT), Map.of()),
            mockContext());
    transformer.addReferenceCount();
    try {
      transformer.tryEvaluate();
      Column result = transformer.getColumn();
      assertEquals(3, result.getPositionCount());
      TsPrimitiveType first = result.getTsPrimitiveType(0);
      assertEquals(TSDataType.INT32, first.getDataType());
      assertEquals(42, first.getInt());
      TsPrimitiveType second = result.getTsPrimitiveType(1);
      assertEquals(TSDataType.TEXT, second.getDataType());
      assertEquals("RUN", second.getBinary().getStringValue(StandardCharsets.UTF_8));
      assertTrue(result.isNull(2));
    } finally {
      transformer.close();
    }
  }

  @Test
  public void testVariantReturningUdfConstructsValues() throws Exception {
    IdentityColumnTransformer input = new IdentityColumnTransformer(INT32, 0);
    input.initFromTsBlock(
        new TsBlock(
            new TimeColumn(2, new long[2]), new IntColumn(2, Optional.empty(), new int[] {1, 2})));
    input.addReferenceCount();
    ScalarFunction function = mock(ScalarFunction.class);
    when(function.evaluate(any(Record.class), any(IoTDBLocal.class)))
        .thenAnswer(call -> new TsPrimitiveType.TsInt(call.<Record>getArgument(0).getInt(0) + 1));

    UserDefineScalarFunctionTransformer transformer =
        new UserDefineScalarFunctionTransformer(
            VARIANT,
            function,
            List.of(input),
            new FunctionArguments(List.of(Type.INT32), Map.of()),
            mockContext());
    transformer.addReferenceCount();
    try {
      transformer.tryEvaluate();
      Column result = transformer.getColumn();
      assertEquals(2, result.getPositionCount());
      assertEquals(2, result.getTsPrimitiveType(0).getInt());
      assertEquals(3, result.getTsPrimitiveType(1).getInt());
    } finally {
      transformer.close();
    }
  }
}
