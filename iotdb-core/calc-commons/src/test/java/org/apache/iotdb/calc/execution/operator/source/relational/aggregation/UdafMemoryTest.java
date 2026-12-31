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

package org.apache.iotdb.calc.execution.operator.source.relational.aggregation;

import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedUserDefinedAggregateAccumulator;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.State;
import org.apache.iotdb.udf.api.customizer.analysis.AggregateFunctionAnalysis;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.relational.AggregateFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.utils.ResultValue;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.read.common.type.IntType;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.udf.api.type.Type.INT32;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class UdafMemoryTest {
  private final IoTDBLocal local =
      (IoTDBLocal)
          Proxy.newProxyInstance(
              IoTDBLocal.class.getClassLoader(),
              new Class<?>[] {IoTDBLocal.class},
              (proxy, method, args) -> null);
  private final FunctionArguments args = new FunctionArguments(List.of(INT32), Map.of());
  private final AggregateFunction fn = new SizedFunction();

  private static Column[] inputs() {
    IntColumnBuilder builder = new IntColumnBuilder(null, 3);
    builder.writeInt(10);
    builder.writeInt(20);
    builder.writeInt(30);
    return new Column[] {builder.build()};
  }

  @Test
  public void groupedTracksSelectedRowsAndMergedStates() {
    GroupedUserDefinedAggregateAccumulator acc =
        new GroupedUserDefinedAggregateAccumulator(fn, args, List.of(IntType.INT32), local);
    long initial = acc.getEstimatedSize();
    acc.setGroupCount(8192);
    long empty = acc.getEstimatedSize();
    assertTrue(empty > initial);
    int[] groups = {0, 1, 0};
    acc.addInput(groups, inputs(), AggregationMask.createSelectedPositions(3, new int[] {0, 2}, 2));
    assertEquals(empty + 8 + 40, acc.getEstimatedSize());
    acc.addInput(groups, inputs(), AggregationMask.createSelectAll(3));
    assertEquals(empty + 2 * 8 + 100, acc.getEstimatedSize());
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    acc.evaluateIntermediate(0, intermediate);
    acc.addIntermediate(new int[] {2}, intermediate.build());
    assertEquals(empty + 3 * 8 + 180, acc.getEstimatedSize());
    acc.reset();
    assertEquals(empty, acc.getEstimatedSize());
    acc.close();
  }

  @Test
  public void singleIncludesStateOnlyAfterInitialization() {
    UserDefinedAggregateFunctionAccumulator acc =
        new UserDefinedAggregateFunctionAccumulator(
            fn.analyze(args), fn, args, List.of(IntType.INT32), local);
    long initial = acc.getEstimatedSize();
    acc.addInput(inputs(), AggregationMask.createSelectAll(3));
    assertEquals(initial + 8 + 60, acc.getEstimatedSize());
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    acc.evaluateIntermediate(intermediate);
    acc.addIntermediate(intermediate.build());
    assertEquals(initial + 8 + 120, acc.getEstimatedSize());
    acc.reset();
    assertEquals(initial + 8, acc.getEstimatedSize());
    acc.close();
  }

  private static class SizedState implements State {
    private int bytes;

    @Override
    public long getEstimatedSize() {
      return 8L + bytes;
    }

    @Override
    public void reset() {
      bytes = 0;
    }

    @Override
    public byte[] serialize() {
      return ByteBuffer.allocate(4).putInt(bytes).array();
    }

    @Override
    public void deserialize(byte[] data) {
      bytes = ByteBuffer.wrap(data).getInt();
    }
  }

  private static class SizedFunction implements AggregateFunction {
    @Override
    public AggregateFunctionAnalysis analyze(FunctionArguments parameters) {
      return new AggregateFunctionAnalysis.Builder().outputDataType(INT32).build();
    }

    @Override
    public State createState() {
      return new SizedState();
    }

    @Override
    public void addInput(State state, Record input) {
      ((SizedState) state).bytes += input.getInt(0);
    }

    @Override
    public void combineState(State state, State rhs) {
      ((SizedState) state).bytes += ((SizedState) rhs).bytes;
    }

    @Override
    public void outputFinal(State state, ResultValue value) {
      value.setInt(((SizedState) state).bytes);
    }
  }
}
