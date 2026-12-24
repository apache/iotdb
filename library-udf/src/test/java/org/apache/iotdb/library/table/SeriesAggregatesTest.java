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

package org.apache.iotdb.library.table;

import org.apache.iotdb.udf.api.State;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;
import org.apache.iotdb.udf.api.utils.ResultValue;

import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SeriesAggregatesTest {
  private static Record row(long time, Object... values) {
    return (Record)
        Proxy.newProxyInstance(
            Record.class.getClassLoader(),
            new Class<?>[] {Record.class},
            (proxy, method, args) -> {
              int i = args == null ? 0 : (Integer) args[0];
              switch (method.getName()) {
                case "size":
                  return values.length + 1;
                case "isNull":
                  return i > 0 && values[i - 1] == null;
                case "getDataType":
                  return i == 0
                      ? Type.TIMESTAMP
                      : values[i - 1] instanceof Boolean ? Type.BOOLEAN : Type.DOUBLE;
                case "getLong":
                  return time;
                case "getBoolean":
                case "getDouble":
                  return values[i - 1];
                default:
                  throw new AssertionError(method);
              }
            });
  }

  private static DoubleColumnBuilder result(SeriesAggregates function, State state) {
    DoubleColumnBuilder out = new DoubleColumnBuilder(null, 1);
    function.outputFinal(state, new ResultValue(out));
    return out;
  }

  @Test
  public void mergeInterleavedDtwAndReset() {
    SeriesAggregates fn = new SeriesAggregates.Dtw();
    State left = fn.createState();
    State right = fn.createState();
    fn.addInput(left, row(3, 3.0, 3.0));
    fn.addInput(left, row(1, 1.0, 2.0));
    fn.addInput(right, row(4, 10.0, 1.0));
    fn.addInput(right, row(2, 2.0, 4.0));
    fn.addInput(right, row(5, null, 1.0));
    byte[] serialized = right.serialize();
    right.reset();
    right.deserialize(serialized);
    fn.combineState(left, right);
    right.reset();
    assertEquals(11.0, result(fn, left).build().getDouble(0), 0.0);
    left.reset();
    assertTrue(result(fn, left).build().isNull(0));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> left.deserialize(Arrays.copyOf(serialized, serialized.length - 1)));
  }

  @Test
  public void qualityAtNanosecondPrecision() {
    SeriesAggregates fn = new SeriesAggregates.Completeness();
    State a = fn.createState(), b = fn.createState();
    long origin = 1700000000000000000L;
    for (int i = 0; i < 12; i++) {
      fn.addInput(i % 2 == 0 ? a : b, row(origin + i, i == 5 ? null : 1.0, false));
    }
    assertTrue(result(fn, a).build().isNull(0));
    State copy = fn.createState();
    copy.deserialize(b.serialize());
    fn.combineState(a, copy);
    assertEquals(11.0 / 12.0, result(fn, a).build().getDouble(0), 1e-12);
    assertThrows(
        UDFArgumentNotValidException.class, () -> fn.addInput(copy, row(origin + 14, 1.0, true)));
    fn.combineState(a, b);
    assertThrows(UDFArgumentNotValidException.class, () -> result(fn, a));
  }

  @Test
  public void rejectOversizeMergedGroup() {
    SeriesAggregates fn = new SeriesAggregates.Period();
    State s = fn.createState();
    for (int i = 0; i < 2049; i++) {
      fn.addInput(s, row(i, 1.0));
    }
    State t = fn.createState();
    t.deserialize(s.serialize());
    assertThrows(UDFArgumentNotValidException.class, () -> fn.combineState(s, t));
  }
}
