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

import org.apache.iotdb.commons.udf.builtin.relational.tvf.WindowTVFUtils;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.TableFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.MapTableFunctionHandle;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.TableFunctionHandle;
import org.apache.iotdb.udf.api.relational.table.TableFunctionProcessorProvider;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.DescribedSchema;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.relational.table.specification.ParameterSpecification;
import org.apache.iotdb.udf.api.relational.table.specification.ScalarParameterSpecification;
import org.apache.iotdb.udf.api.relational.table.specification.TableParameterSpecification;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.ColumnBuilder;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.iotdb.library.table.Arguments.limit;
import static org.apache.iotdb.library.table.Arguments.require;

/**
 * One ordered series per partition. The engine automatically appends the partition keys to the
 * proper output columns of a user-defined table function.
 */
abstract class SeriesTableFunction implements TableFunction {
  static final String METHOD = "METHOD";
  static final String WINDOW_SIZE = "WINDOW_SIZE";
  static final String OUTPUT = "OUTPUT";
  static final String THRESHOLD = "THRESHOLD";
  static final String START_TIME = "START_TIME";

  static final int MAX_ROWS = 65536;
  static final int QUADRATIC_ROWS = 4096;
  static final String DATA = "DATA";
  private static final String WIDTH = "width";
  final String name;

  record Field(String name, Type type) {}

  static final Field TIME = new Field("time", Type.TIMESTAMP);
  static final Field INDEX = new Field("idx", Type.INT64);
  static final Field VALUE = new Field("value", Type.DOUBLE);
  private final List<ParameterSpecification> specs = new ArrayList<>();
  private final int minColumns;
  private final int maxColumns;

  SeriesTableFunction(String name, int minColumns, int maxColumns) {
    this.name = name;
    this.minColumns = minColumns;
    this.maxColumns = maxColumns;
    specs.add(
        TableParameterSpecification.builder().name(DATA).setSemantics().ascendingOrder().build());
  }

  final void parameter(String key, Type type, Object defaultValue) {
    ScalarParameterSpecification.Builder builder =
        ScalarParameterSpecification.builder().name(key).type(type);
    if (defaultValue != null) {
      builder.defaultValue(defaultValue);
    }
    specs.add(builder.build());
  }

  @Override
  public List<ParameterSpecification> getArgumentsSpecifications() {
    return List.copyOf(specs);
  }

  List<Field> fields(Options options) {
    return List.of(TIME, VALUE);
  }

  void validate(Options options) {
    // Functions with scalar parameters validate them before the handle is sent to workers.
  }

  boolean presenceOnly() {
    return false;
  }

  abstract TableFunctionDataProcessor newProcessor(Options options);

  @Override
  public TableFunctionAnalysis analyze(Map<String, Argument> arguments) {
    TableArgument data = (TableArgument) arguments.get(DATA);
    require(
        data.getOrderBy().size() == 1,
        LibraryUdfMessages
            .EXCEPTION_ARG_NEEDS_ONE_TIMESTAMP_OR_INT64_ORDERING_COLUMN_OUTSIDE_PARTITION_BY_E09FFD81,
        name);
    int time =
        WindowTVFUtils.findColumnIndex(
            data, data.getOrderBy().get(0), Set.of(Type.TIMESTAMP, Type.INT64));
    Set<Integer> excluded = new HashSet<>(WindowTVFUtils.getPartitionIndexes(data));
    require(
        !excluded.contains(time),
        LibraryUdfMessages
            .EXCEPTION_ARG_NEEDS_ONE_TIMESTAMP_OR_INT64_ORDERING_COLUMN_OUTSIDE_PARTITION_BY_E09FFD81,
        name);
    DescribedSchema.Builder schema = DescribedSchema.builder();
    List<Integer> required = new ArrayList<>();
    required.add(time);
    excluded.add(time);
    if (presenceOnly()) {
      for (int i = 0; i < data.size(); i++) {
        if (!excluded.contains(i)) {
          required.add(i);
        }
      }
    } else {
      required.addAll(WindowTVFUtils.getCalculationIndexes(data, excluded, null));
    }
    int width = required.size() - 1;
    if (minColumns == maxColumns) {
      require(
          width == minColumns,
          LibraryUdfMessages
              .EXCEPTION_FUNCTION_ARG_REQUIRES_EXACTLY_ARG_VALUE_COLUMNS_BUT_GOT_ARG_54137F37,
          name,
          minColumns,
          width);
    } else {
      require(
          width >= minColumns && width <= maxColumns,
          LibraryUdfMessages.EXCEPTION_ARG_REQUIRES_BETWEEN_ARG_AND_ARG_VALUE_COLUMNS_31C5395D,
          name,
          minColumns,
          maxColumns);
    }

    MapTableFunctionHandle handle = new MapTableFunctionHandle();

    handle.addProperty(WIDTH, width);
    for (ParameterSpecification spec : specs) {
      if (spec instanceof ScalarParameterSpecification) {
        String key = spec.getName();
        Object v = ((ScalarArgument) arguments.get(key)).getValue();
        require(
            v != null, LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099, key, name);
        handle.addProperty(key, v);
      }
    }
    Options options = new Options(handle, name);
    validate(options);
    for (Field field : fields(options)) {
      require(
          data.getPartitionBy().stream().noneMatch(field.name()::equalsIgnoreCase),
          LibraryUdfMessages
              .EXCEPTION_ARG_CANNOT_USE_PARTITION_COLUMN_ARG_AS_AN_OUTPUT_COLUMN_23896A53,
          name,
          field.name());
      schema.addField(field.name(), field.type());
    }
    return TableFunctionAnalysis.builder()
        .properColumnSchema(schema.build())
        .requireRecordSnapshot(false)
        .requiredColumns(DATA, required)
        .handle(handle)
        .build();
  }

  @Override
  public TableFunctionHandle createTableFunctionHandle() {
    return new MapTableFunctionHandle();
  }

  @Override
  public TableFunctionProcessorProvider getProcessorProvider(TableFunctionHandle handle) {
    Options options = new Options((MapTableFunctionHandle) handle, name);
    return new TableFunctionProcessorProvider() {
      @Override
      public TableFunctionDataProcessor getDataProcessor() {
        return newProcessor(options);
      }
    };
  }

  abstract class OrderedProcessor implements TableFunctionDataProcessor {
    private boolean initialized;
    private long previous;

    @Override
    public final void process(Record input, List<ColumnBuilder> builders, ColumnBuilder ignored) {
      require(
          !input.isNull(0) && (!initialized || input.getLong(0) > previous),
          LibraryUdfMessages
              .EXCEPTION_FUNCTION_ARG_REQUIRES_STRICTLY_INCREASING_NON_NULL_TIMESTAMPS_IN_EACH_PARTITION_3C4D4D26,
          name);
      previous = input.getLong(0);
      initialized = true;
      accept(previous, input, builders);
    }

    abstract void accept(long time, Record input, List<ColumnBuilder> builders);
  }

  /** Algorithms that require the entire partition retain a bounded numeric snapshot. */
  abstract static class Buffered extends SeriesTableFunction {
    private final int maxRows;

    Buffered(String name) {
      this(name, 2 * MAX_ROWS);
    }

    Buffered(String name, int maxRows) {
      this(name, 1, 1, maxRows);
    }

    Buffered(String name, int minColumns, int maxColumns, int maxRows) {
      super(name, minColumns, maxColumns);
      this.maxRows = maxRows;
    }

    boolean keepMissing() {
      return false;
    }

    abstract void evaluate(List<SeriesPoint> points, Options options, Output output)
        throws Exception;

    @Override
    TableFunctionDataProcessor newProcessor(Options options) {
      return new Processor(options);
    }

    private final class Processor extends OrderedProcessor {
      private final List<SeriesPoint> points = new ArrayList<>();
      private final Options options;
      private final int width;
      private int count;

      Processor(Options options) {
        this.options = options;
        width = options.integer(WIDTH);
      }

      @Override
      void accept(long time, Record input, List<ColumnBuilder> builders) {
        limit(++count, maxRows, name, LibraryUdfMessages.EXCEPTION_ROWS_DF347A37);
        limit((long) count * width, 1_048_576, name, LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
        double[] values = new double[width];
        for (int i = 0; i < width; i++) {
          values[i] = Arguments.number(input, 1 + i);
          if (!keepMissing() && !Double.isFinite(values[i])) {
            return;
          }
        }
        // Preserve the source precision for single-column repair after numeric promotion.
        points.add(new SeriesPoint(time, width == 1 && input.getDataType(1) == Type.FLOAT, values));
      }

      @Override
      public void finish(List<ColumnBuilder> builders, ColumnBuilder ignored) {
        if (points.isEmpty()) {
          return;
        }
        try {
          evaluate(points, options, new Output(builders, fields(options), name));
        } catch (UDFException e) {
          throw e;
        } catch (Exception e) {
          throw new UDFException(
              String.format(
                  LibraryUdfMessages.EXCEPTION_CANNOT_EVALUATE_ARG_FOR_ARG_INPUT_ROWS_7CE48D1C,
                  name,
                  points.size()),
              e);
        } finally {
          points.clear();
        }
      }
    }
  }

  record Options(MapTableFunctionHandle handle, String function) {
    int integer(String key) {
      return (int) handle.getProperty(key);
    }

    long ticks(String key) {
      return (long) handle.getProperty(key);
    }

    double number(String key) {
      return (double) handle.getProperty(key);
    }

    boolean flag(String key) {
      return (boolean) handle.getProperty(key);
    }

    String text(String key) {
      return (String) handle.getProperty(key);
    }

    String choice(String key, String... allowed) {
      String value = text(key).toLowerCase(Locale.ROOT);
      check(List.of(allowed).contains(value), key);
      return value;
    }

    void check(boolean valid, String key) {
      require(
          valid, LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099, key, function);
    }

    int positive(String key, int max) {
      int value = integer(key);
      check(value > 0 && value <= max, key);
      return value;
    }
  }

  static final class Output {
    private final List<ColumnBuilder> builders;
    private final List<Field> fields;
    private final String function;
    private int emitted;

    Output(List<ColumnBuilder> builders, List<Field> fields, String function) {
      this.builders = builders;
      this.fields = fields;
      this.function = function;
    }

    void emit(Object... values) {
      require(
          values.length == fields.size(),
          LibraryUdfMessages
              .EXCEPTION_INVALID_INPUT_SHAPE_OR_PARAMETER_COMBINATION_FOR_ARG_396272F6,
          function);
      limit(++emitted, 2 * MAX_ROWS, function, LibraryUdfMessages.EXCEPTION_OUTPUT_ROWS_1F73947F);
      for (int i = 0; i < values.length; i++) {
        WindowTVFUtils.writeValue(builders.get(i), values[i], fields.get(i).type());
      }
    }
  }
}
