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

package org.apache.iotdb.commons.queryengine.plan.relational.function.tvf;

import org.apache.iotdb.ainode.rpc.thrift.TForecastReq;
import org.apache.iotdb.ainode.rpc.thrift.TForecastResp;
import org.apache.iotdb.calc.execution.operator.process.function.partition.Slice;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.ClassifyTableFunction.ClassifyDataProcessor;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.ClassifyTableFunction.ClassifyTableFunctionHandle;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.ForecastTableFunction.ForecastDataProcessor;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.ForecastTableFunction.ForecastTableFunctionHandle;
import org.apache.iotdb.commons.queryengine.plan.udf.UDTFForecast;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.type.Type;
import org.apache.iotdb.udf.api.utils.RowImpl;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TsBlockSerde;
import org.junit.After;
import org.junit.Test;
import org.mockito.InOrder;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AINodeInputWindowTest {
  private static final TsBlockSerde SERDE = new TsBlockSerde();
  private static final List<Type> TABLE_TYPES = Arrays.asList(Type.TIMESTAMP, Type.DOUBLE);
  private static final List<TSDataType> TABLE_STORAGE_TYPES =
      Arrays.asList(TSDataType.TIMESTAMP, TSDataType.DOUBLE);
  private static final TSDataType[] TREE_STORAGE_TYPES = {TSDataType.DOUBLE, TSDataType.INT64};
  private static final String MODEL = "window-test";
  private static final double FORECAST_VALUE = 42;
  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private final int previousLimit = config.getAINodeMaxInputLength();

  @After
  public void restoreInputLimit() {
    config.setAINodeMaxInputLength(previousLimit);
  }

  @Test
  public void testClassifyHandleRoundTripPreservesColumnTypes() {
    ClassifyTableFunctionHandle original =
        new ClassifyTableFunctionHandle(
            MODEL, 8192, Arrays.asList(Type.INT32, Type.INT64, Type.FLOAT, Type.DOUBLE));
    ClassifyTableFunctionHandle restored = new ClassifyTableFunctionHandle();

    restored.deserialize(original.serialize());

    assertEquals(original, restored);
  }

  @Test
  public void testTableForecastSerializesMultipleTargetsInSchemaOrder() {
    RequestRecorder rpc = new RequestRecorder(false);
    Map<String, Argument> arguments = forecastArguments(false, 1);
    arguments.put(
        "TARGETS",
        new TableArgument(
            Arrays.asList(Optional.of("time"), Optional.of("first"), Optional.of("second")),
            Arrays.asList(Type.TIMESTAMP, Type.DOUBLE, Type.INT32),
            Collections.emptyList(),
            Collections.emptyList(),
            false));
    ForecastDataProcessor forecast = forecastProcessor(arguments, rpc);
    Record record = mock(Record.class);
    when(record.getLong(0)).thenReturn(5L);
    when(record.getDouble(1)).thenReturn(1.25);
    when(record.getInt(2)).thenReturn(9);
    List<ColumnBuilder> output =
        builders(TSDataType.TIMESTAMP, TSDataType.DOUBLE, TSDataType.INT32);

    forecast.process(record, output, null);
    forecast.finish(output, null);

    assertEquals(5L, rpc.input.getTimeByIndex(0));
    assertEquals(2, rpc.input.getValueColumnCount());
    assertEquals(1.25, rpc.input.getColumn(0).getDouble(0), 0);
    assertEquals(9.0, rpc.input.getColumn(1).getDouble(0), 0);
    assertEquals(6L, output.get(0).build().getLong(0));
    assertEquals(42.0, output.get(1).build().getDouble(0), 0);
    assertEquals(43, output.get(2).build().getInt(0));
  }

  @Test
  public void testLatest2880RowsAcrossArrivalOrders() throws Exception {
    config.setAINodeMaxInputLength(2880);
    List<Input> ascending = new ArrayList<>();
    for (int time = 1; time <= 5760; time++) {
      ascending.add(new Input((long) time, 10.0 * time));
    }
    List<Input> expected = ascending.subList(2880, 5760);
    List<Input> descending = new ArrayList<>(ascending);
    Collections.reverse(descending);
    List<Input> shuffled = new ArrayList<>(ascending);
    Collections.shuffle(shuffled, new Random(47));

    for (List<Input> input : Arrays.asList(ascending, descending, shuffled)) {
      assertAllEntrypoints(input, expected, false, 0, 5761L);
    }
  }

  @Test
  public void testCutoffTiesBoundaryAndShortInput() throws Exception {
    config.setAINodeMaxInputLength(3);
    Input latest = new Input(12L, 120.0);
    Input firstTie = new Input(11L, 111.0);
    Input middleTie = new Input(11L, 112.0);
    Input lastTie = new Input(11L, 113.0);

    assertAllEntrypoints(
        Arrays.asList(latest, firstTie, middleTie, new Input(10L, 100.0), lastTie),
        Arrays.asList(middleTie, lastTie, latest),
        true,
        1,
        13);
    assertAllEntrypoints(
        Arrays.asList(latest, firstTie, middleTie),
        Arrays.asList(firstTie, middleTie, latest),
        false,
        1,
        13);
    assertAllEntrypoints(
        Collections.singletonList(latest), Collections.singletonList(latest), false, 1, 13);

    config.setAINodeMaxInputLength(1);
    assertAllEntrypoints(
        Arrays.asList(latest, firstTie), Collections.singletonList(latest), true, 1, 13);
  }

  @Test
  public void testExistingNullHandling() throws Exception {
    config.setAINodeMaxInputLength(2);
    List<Input> rows = Arrays.asList(new Input(3L, null), new Input(null, 10.0));
    List<Input> selected = Arrays.asList(new Input(0L, 10.0), rows.get(0));

    RequestRecorder forecastRpc = new RequestRecorder(false);
    ForecastDataProcessor forecast = forecastProcessor(false, 1, forecastRpc);
    List<ColumnBuilder> forecastOutput = forecastBuilders(false);
    feedTable(forecast, rows, forecastOutput);
    forecast.finish(forecastOutput, null);
    assertWindow(selected, forecastRpc.input, Double.NaN);

    RequestRecorder classifyRpc = new RequestRecorder(true);
    ClassifyDataProcessor classify = classifyProcessor(classifyRpc);
    List<ColumnBuilder> classifyOutput = builders(TSDataType.TIMESTAMP, TSDataType.INT32);
    feedTable(classify, rows, classifyOutput);
    classify.finish(classifyOutput, null);
    assertWindow(selected, classifyRpc.input, 0.0);

    ForecastDataProcessor preserveForecast = forecastProcessor(true, 1, new RequestRecorder(false));
    assertThrows(
        IoTDBRuntimeException.class,
        () -> feedTable(preserveForecast, rows, forecastBuilders(true)));

    RequestRecorder treeRpc = new RequestRecorder(false);
    UDTFForecast tree = treeForecast(false, 1, treeRpc);
    PointCollector collector = mock(PointCollector.class);
    tree.transform(treeRow(rows.get(0)), collector);
    tree.terminate(collector);
    assertTrue(treeRpc.input.getColumn(0).isNull(0));
  }

  private void assertAllEntrypoints(
      List<Input> arrivals, List<Input> selected, boolean preserve, long interval, long nextTime)
      throws Exception {
    RequestRecorder forecastRpc = new RequestRecorder(false);
    ForecastDataProcessor forecast = forecastProcessor(preserve, interval, forecastRpc);
    List<ColumnBuilder> forecastOutput = forecastBuilders(preserve);
    feedTable(forecast, arrivals, forecastOutput);
    forecast.finish(forecastOutput, null);
    assertWindow(selected, forecastRpc.input, Double.NaN);
    Column outputTimes = forecastOutput.get(0).build();
    Column outputValues = forecastOutput.get(1).build();
    int forecastRow = preserve ? arrivals.size() : 0;
    assertEquals(forecastRow + 1, outputTimes.getPositionCount());
    assertEquals(nextTime, outputTimes.getLong(forecastRow));
    assertEquals(FORECAST_VALUE, outputValues.getDouble(forecastRow), 0.0);
    if (preserve) {
      Column isInput = forecastOutput.get(2).build();
      for (int index = 0; index < arrivals.size(); index++) {
        Input arrival = arrivals.get(index);
        assertEquals(arrival.time.longValue(), outputTimes.getLong(index));
        assertEquals(arrival.value, outputValues.getDouble(index), 0.0);
        assertTrue(isInput.getBoolean(index));
      }
      assertFalse(isInput.getBoolean(forecastRow));
    }

    RequestRecorder classifyRpc = new RequestRecorder(true);
    ClassifyDataProcessor classify = classifyProcessor(classifyRpc);
    List<ColumnBuilder> classifyOutput = builders(TSDataType.TIMESTAMP, TSDataType.INT32);
    feedTable(classify, arrivals, classifyOutput);
    classify.finish(classifyOutput, null);
    assertWindow(selected, classifyRpc.input, 0);
    Column categoryTimes = classifyOutput.get(0).build();
    Column categories = classifyOutput.get(1).build();
    assertEquals(selected.size(), categoryTimes.getPositionCount());
    assertEquals(selected.size(), categories.getPositionCount());
    for (int index = 0; index < selected.size(); index++) {
      assertEquals(selected.get(index).time.longValue(), categoryTimes.getLong(index));
      assertEquals(selected.get(index).value.intValue(), categories.getInt(index));
    }

    RequestRecorder treeRpc = new RequestRecorder(false);
    UDTFForecast tree = treeForecast(preserve, interval, treeRpc);
    PointCollector collector = mock(PointCollector.class);
    for (Input arrival : arrivals) {
      tree.transform(treeRow(arrival), collector);
    }
    tree.terminate(collector);
    assertWindow(selected, treeRpc.input, Double.NaN);
    InOrder delivery = inOrder(collector);
    if (preserve) {
      for (Input arrival : arrivals) {
        delivery.verify(collector).putDouble(arrival.time, arrival.value);
      }
    }
    delivery.verify(collector).putDouble(nextTime, FORECAST_VALUE);
    delivery.verifyNoMoreInteractions();
  }

  private static ForecastDataProcessor forecastProcessor(
      boolean preserve, long interval, RequestRecorder rpc) {
    return forecastProcessor(forecastArguments(preserve, interval), rpc);
  }

  private static Map<String, Argument> forecastArguments(boolean preserve, long interval) {
    Map<String, Argument> arguments = tableArguments("TARGETS");
    arguments.put("OUTPUT_LENGTH", new ScalarArgument(Type.INT32, 1));
    arguments.put("OUTPUT_START_TIME", new ScalarArgument(Type.TIMESTAMP, Long.MIN_VALUE));
    arguments.put("OUTPUT_INTERVAL", new ScalarArgument(Type.INT64, interval));
    arguments.put("PRESERVE_INPUT", new ScalarArgument(Type.BOOLEAN, preserve));
    arguments.put("MODEL_OPTIONS", new ScalarArgument(Type.STRING, ""));
    return arguments;
  }

  private static ForecastDataProcessor forecastProcessor(
      Map<String, Argument> arguments, RequestRecorder rpc) {
    TableFunctionAnalysis analysis = new ForecastTableFunction().analyze(arguments);
    ForecastTableFunctionHandle handle = new ForecastTableFunctionHandle();
    handle.deserialize(analysis.getTableFunctionHandle().serialize());
    return new ForecastDataProcessor(handle) {
      @Override
      TForecastResp invokeForecast(TForecastReq request) {
        return rpc.reply(request);
      }
    };
  }

  private static ClassifyDataProcessor classifyProcessor(RequestRecorder rpc) throws Exception {
    TableFunctionAnalysis analysis = new ClassifyTableFunction().analyze(tableArguments("INPUT"));
    ClassifyTableFunctionHandle handle = new ClassifyTableFunctionHandle();
    handle.deserialize(analysis.getTableFunctionHandle().serialize());
    return new ClassifyDataProcessor(handle) {
      @Override
      TForecastResp invokeForecast(TForecastReq request) {
        return rpc.reply(request);
      }
    };
  }

  private static UDTFForecast treeForecast(boolean preserve, long interval, RequestRecorder rpc)
      throws Exception {
    UDTFForecast tree =
        new UDTFForecast() {
          @Override
          protected TForecastResp invokeForecast(TForecastReq request) {
            return rpc.reply(request);
          }
        };
    Map<String, String> attributes = new HashMap<>();
    attributes.put("MODEL_ID", MODEL);
    attributes.put("OUTPUT_LENGTH", "1");
    attributes.put("OUTPUT_INTERVAL", Long.toString(interval));
    attributes.put("PRESERVE_INPUT", Boolean.toString(preserve));
    tree.beforeStart(
        new UDFParameters(
            Collections.singletonList("value"), Collections.singletonList(Type.DOUBLE), attributes),
        new UDTFConfigurations(ZoneOffset.UTC));
    return tree;
  }

  private static Map<String, Argument> tableArguments(String tableParameter) {
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put(
        tableParameter,
        new TableArgument(
            Arrays.asList(Optional.of("time"), Optional.of("value")),
            TABLE_TYPES,
            Collections.emptyList(),
            Collections.emptyList(),
            false));
    arguments.put("MODEL_ID", new ScalarArgument(Type.STRING, MODEL));
    arguments.put("TIMECOL", new ScalarArgument(Type.STRING, "time"));
    return arguments;
  }

  private static void feedTable(
      TableFunctionDataProcessor processor, List<Input> rows, List<ColumnBuilder> output) {
    TsBlockBuilder source = new TsBlockBuilder(rows.size(), TABLE_STORAGE_TYPES);
    for (Input row : rows) {
      source.getTimeColumnBuilder().writeLong(0);
      if (row.time == null) {
        source.getColumnBuilder(0).appendNull();
      } else {
        source.getColumnBuilder(0).writeLong(row.time);
      }
      if (row.value == null) {
        source.getColumnBuilder(1).appendNull();
      } else {
        source.getColumnBuilder(1).writeDouble(row.value);
      }
      source.declarePosition();
    }
    Slice slice =
        new Slice(
            0,
            rows.size(),
            source.build().getValueColumns(),
            Arrays.asList(0, 1),
            Collections.emptyList(),
            TABLE_TYPES);
    Iterator<Record> records = slice.getRequiredRecordIterator(false);
    while (records.hasNext()) {
      processor.process(records.next(), output, null);
    }
  }

  private static List<ColumnBuilder> forecastBuilders(boolean preserve) {
    return preserve
        ? builders(TSDataType.TIMESTAMP, TSDataType.DOUBLE, TSDataType.BOOLEAN)
        : builders(TSDataType.TIMESTAMP, TSDataType.DOUBLE);
  }

  private static List<ColumnBuilder> builders(TSDataType... types) {
    return Arrays.asList(new TsBlockBuilder(Arrays.asList(types)).getValueColumnBuilders());
  }

  private static RowImpl treeRow(Input row) {
    RowImpl input = new RowImpl(TREE_STORAGE_TYPES);
    input.setRowRecord(new Object[] {row.value, row.time});
    return input;
  }

  private static void assertWindow(List<Input> selected, TsBlock input, double nullValue) {
    assertEquals(selected.size(), input.getPositionCount());
    assertEquals(1, input.getValueColumnCount());
    for (int index = 0; index < selected.size(); index++) {
      Input expected = selected.get(index);
      assertEquals(expected.time.longValue(), input.getTimeByIndex(index));
      assertEquals(
          expected.value == null ? nullValue : expected.value,
          input.getColumn(0).getDouble(index),
          0);
    }
  }

  private static final class Input {
    private final Long time;
    private final Double value;

    private Input(Long time, Double value) {
      this.time = time;
      this.value = value;
    }
  }

  private static final class RequestRecorder {
    private final boolean classify;
    private TsBlock input;

    private RequestRecorder(boolean classify) {
      this.classify = classify;
    }

    private TForecastResp reply(TForecastReq request) {
      input = SERDE.deserialize(request.bufferForInputData());
      int expectedLength = classify ? input.getPositionCount() : 1;
      assertEquals(expectedLength, request.getOutputLength());
      int columnCount = classify ? 1 : input.getValueColumnCount();
      TsBlockBuilder response =
          new TsBlockBuilder(Collections.nCopies(columnCount, TSDataType.DOUBLE));
      for (int index = 0; index < expectedLength; index++) {
        response.getTimeColumnBuilder().writeLong(index);
        for (int column = 0; column < columnCount; column++) {
          response
              .getColumnBuilder(column)
              .writeDouble(
                  classify ? input.getColumn(0).getDouble(index) : FORECAST_VALUE + column);
        }
        response.declarePosition();
      }
      try {
        return new TForecastResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
            .setForecastResult(Collections.singletonList(SERDE.serialize(response.build())));
      } catch (IOException exception) {
        throw new AssertionError(exception);
      }
    }
  }
}
