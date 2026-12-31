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

import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.TableFunctionHandle;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.relational.table.specification.ParameterSpecification;
import org.apache.iotdb.udf.api.relational.table.specification.ScalarParameterSpecification;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.column.BooleanColumnBuilder;
import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Exercise analysis, transport of the function handle and execution with typed TsFile columns. */
final class TableUdfTestSupport {
  private TableUdfTestSupport() {
    // Static test helpers.
  }

  static Record record(Object... fields) {
    return (Record)
        Proxy.newProxyInstance(
            Record.class.getClassLoader(),
            new Class<?>[] {Record.class},
            (proxy, method, args) -> {
              if ("size".equals(method.getName())) {
                return fields.length;
              }
              Object field = fields[(int) args[0]];
              return switch (method.getName()) {
                case "isNull" -> field == null;
                case "getDataType" -> type(field);
                case "getLong", "getDouble", "getInt", "getString", "getFloat", "getBoolean" ->
                    field;
                default -> throw new AssertionError(method);
              };
            });
  }

  private static Type type(Object field) {
    if (field instanceof Boolean) {
      return Type.BOOLEAN;
    }
    if (field instanceof Integer) {
      return Type.INT32;
    }
    if (field instanceof Long) {
      return Type.INT64;
    }
    if (field instanceof Float) {
      return Type.FLOAT;
    }
    if (field instanceof String) {
      return Type.STRING;
    }
    return Type.DOUBLE;
  }

  static Object[][] series(double... values) {
    Object[][] rows = new Object[values.length][];
    for (int i = 0; i < values.length; i++) {
      rows[i] = new Object[] {1000L * (i + 1), values[i]};
    }
    return rows;
  }

  static Column[] run(SeriesTableFunction fn, Object[][] rows) {
    return run(fn, rows, Map.of());
  }

  static Column[] run(SeriesTableFunction fn, Object[][] rows, Map<String, Object> options) {
    List<Type> types = new ArrayList<>();
    List<Optional<String>> names = new ArrayList<>();
    types.add(Type.TIMESTAMP);
    names.add(Optional.of("time"));
    for (int i = 1; i < rows[0].length; i++) {
      types.add(type(rows[0][i]));
      names.add(Optional.of("v" + i));
    }
    TableArgument data = new TableArgument(names, types, List.of(), List.of("time"), false);
    TableFunctionAnalysis analysis = analyze(fn, data, options);
    assertEquals(
        IntStream.range(0, types.size()).boxed().toList(),
        analysis.getRequiredColumns().get("DATA"));
    TableFunctionHandle handle = fn.createTableFunctionHandle();
    handle.deserialize(analysis.getTableFunctionHandle().serialize());
    TableFunctionDataProcessor processor = fn.getProcessorProvider(handle).getDataProcessor();
    List<ColumnBuilder> builders =
        analysis.getProperColumnSchema().orElseThrow().getFields().stream()
            .map(f -> builder(f.getType()))
            .toList();
    for (Object[] row : rows) {
      processor.process(record(row), builders, null);
    }
    processor.finish(builders, null);
    return builders.stream().map(ColumnBuilder::build).toArray(Column[]::new);
  }

  static TableFunctionAnalysis analyze(
      SeriesTableFunction fn, TableArgument data, Map<String, Object> options) {
    Map<String, Argument> args = new HashMap<>();
    args.put("DATA", data);
    for (ParameterSpecification spec : fn.getArgumentsSpecifications()) {
      if (spec instanceof ScalarParameterSpecification scalar) {
        String key = spec.getName();
        Object v =
            options.containsKey(key) ? options.get(key) : spec.getDefaultValue().orElseThrow();
        args.put(key, new ScalarArgument(scalar.getType(), v));
      }
    }
    assertTrue(args.keySet().containsAll(options.keySet()));
    return fn.analyze(args);
  }

  private static ColumnBuilder builder(Type type) {
    return switch (type) {
      case DOUBLE -> new DoubleColumnBuilder(null, 8);
      case TIMESTAMP, INT64 -> new LongColumnBuilder(null, 8);
      case BOOLEAN -> new BooleanColumnBuilder(null, 8);
      case INT32 -> new IntColumnBuilder(null, 8);
      default -> throw new AssertionError(type);
    };
  }

  static void values(Column col, double... expected) {
    assertEquals(expected.length, col.getPositionCount());
    for (int i = 0; i < expected.length; i++) {
      assertFalse(col.isNull(i));
      assertEquals("row " + i, expected[i], col.getDouble(i), 1e-8);
    }
  }

  static void keys(Column col, long... expected) {
    assertArrayEquals(
        expected, IntStream.range(0, col.getPositionCount()).mapToLong(col::getLong).toArray());
  }

  static void counts(Column col, int... expected) {
    assertArrayEquals(
        expected, IntStream.range(0, col.getPositionCount()).map(col::getInt).toArray());
  }
}
