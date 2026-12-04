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
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.relational.function.AsyncTableFunctionDataProcessor;
import org.apache.iotdb.commons.queryengine.plan.relational.function.ITableFunctionAINodeService.ForecastCancellation;
import org.apache.iotdb.commons.queryengine.plan.relational.utils.ResultColumnAppender;
import org.apache.iotdb.commons.queryengine.plan.udf.LatestTimeWindow;
import org.apache.iotdb.commons.queryengine.plan.udf.LatestTimeWindow.Sample;
import org.apache.iotdb.commons.queryengine.plan.udf.TableUDFUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.udf.api.relational.TableFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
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

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TsBlockSerde;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.TableFunctionUtils.checkType;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.TableFunctionUtils.parseOptions;
import static org.apache.iotdb.commons.queryengine.plan.relational.utils.ResultColumnAppender.createResultColumnAppender;
import static org.apache.iotdb.commons.queryengine.plan.udf.ForecastTimeUtils.calculateForecastInterval;
import static org.apache.iotdb.commons.queryengine.plan.udf.ForecastTimeUtils.calculateForecastOutputTime;
import static org.apache.iotdb.commons.queryengine.plan.udf.ForecastTimeUtils.calculateForecastStartTime;
import static org.apache.iotdb.commons.udf.builtin.relational.tvf.WindowTVFUtils.findColumnIndex;

public class ForecastTableFunction implements TableFunction {

  public static class ForecastTableFunctionHandle implements TableFunctionHandle {
    protected String modelId;
    protected int maxInputLength;
    protected int outputLength;
    protected long outputStartTime;
    protected long outputInterval;
    protected boolean keepInput;
    protected Map<String, String> options;
    protected List<Type> targetColumntypes;

    public ForecastTableFunctionHandle() {}

    public ForecastTableFunctionHandle(
        boolean keepInput,
        int maxInputLength,
        String modelId,
        Map<String, String> options,
        int outputLength,
        long outputStartTime,
        long outputInterval,
        List<Type> targetColumntypes) {
      this.keepInput = keepInput;
      this.maxInputLength = maxInputLength;
      this.modelId = modelId;
      this.options = options;
      this.outputLength = outputLength;
      this.outputStartTime = outputStartTime;
      this.outputInterval = outputInterval;
      this.targetColumntypes = targetColumntypes;
    }

    @Override
    public byte[] serialize() {
      try (PublicBAOS publicBAOS = new PublicBAOS();
          DataOutputStream outputStream = new DataOutputStream(publicBAOS)) {
        ReadWriteIOUtils.write(modelId, outputStream);
        ReadWriteIOUtils.write(maxInputLength, outputStream);
        ReadWriteIOUtils.write(outputLength, outputStream);
        ReadWriteIOUtils.write(outputStartTime, outputStream);
        ReadWriteIOUtils.write(outputInterval, outputStream);
        ReadWriteIOUtils.write(keepInput, outputStream);
        ReadWriteIOUtils.write(options, outputStream);
        ReadWriteIOUtils.write(targetColumntypes.size(), outputStream);
        for (Type type : targetColumntypes) {
          ReadWriteIOUtils.write(type.getType(), outputStream);
        }
        outputStream.flush();
        return publicBAOS.toByteArray();
      } catch (IOException e) {
        throw new IoTDBRuntimeException(
            String.format(QueryMessages.SERIALIZE_FORECAST_HANDLE_ERROR, e.getMessage()),
            TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
      }
    }

    @Override
    public void deserialize(byte[] bytes) {
      ByteBuffer buffer = ByteBuffer.wrap(bytes);
      this.modelId = ReadWriteIOUtils.readString(buffer);
      this.maxInputLength = ReadWriteIOUtils.readInt(buffer);
      this.outputLength = ReadWriteIOUtils.readInt(buffer);
      this.outputStartTime = ReadWriteIOUtils.readLong(buffer);
      this.outputInterval = ReadWriteIOUtils.readLong(buffer);
      this.keepInput = ReadWriteIOUtils.readBoolean(buffer);
      this.options = ReadWriteIOUtils.readMap(buffer);
      int size = ReadWriteIOUtils.readInt(buffer);
      this.targetColumntypes = new ArrayList<>(size);
      for (int i = 0; i < size; i++) {
        targetColumntypes.add(Type.valueOf(ReadWriteIOUtils.readByte(buffer)));
      }
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      ForecastTableFunctionHandle that = (ForecastTableFunctionHandle) o;
      return maxInputLength == that.maxInputLength
          && outputLength == that.outputLength
          && outputStartTime == that.outputStartTime
          && outputInterval == that.outputInterval
          && keepInput == that.keepInput
          && Objects.equals(modelId, that.modelId)
          && Objects.equals(options, that.options)
          && Objects.equals(targetColumntypes, that.targetColumntypes);
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          modelId,
          maxInputLength,
          outputLength,
          outputStartTime,
          outputInterval,
          keepInput,
          options,
          targetColumntypes);
    }
  }

  protected static final String TARGETS_PARAMETER_NAME = "TARGETS";
  protected static final String MODEL_ID_PARAMETER_NAME = "MODEL_ID";
  protected static final String OUTPUT_LENGTH_PARAMETER_NAME = "OUTPUT_LENGTH";
  protected static final int DEFAULT_OUTPUT_LENGTH = 96;
  protected static final String OUTPUT_START_TIME = "OUTPUT_START_TIME";
  public static final long DEFAULT_OUTPUT_START_TIME = Long.MIN_VALUE;
  protected static final String OUTPUT_INTERVAL = "OUTPUT_INTERVAL";
  public static final long DEFAULT_OUTPUT_INTERVAL = 0L;
  public static final String TIMECOL_PARAMETER_NAME = "TIMECOL";
  protected static final String DEFAULT_TIME_COL = "time";
  protected static final String KEEP_INPUT_PARAMETER_NAME = "PRESERVE_INPUT";
  protected static final Boolean DEFAULT_KEEP_INPUT = Boolean.FALSE;
  protected static final String IS_INPUT_COLUMN_NAME = "is_input";
  protected static final String OPTIONS_PARAMETER_NAME = "MODEL_OPTIONS";
  protected static final String DEFAULT_OPTIONS = "";

  @Override
  public List<ParameterSpecification> getArgumentsSpecifications() {
    return Arrays.asList(
        TableParameterSpecification.builder().name(TARGETS_PARAMETER_NAME).setSemantics().build(),
        ScalarParameterSpecification.builder()
            .name(MODEL_ID_PARAMETER_NAME)
            .type(Type.STRING)
            .build(),
        ScalarParameterSpecification.builder()
            .name(OUTPUT_LENGTH_PARAMETER_NAME)
            .type(Type.INT32)
            .defaultValue(DEFAULT_OUTPUT_LENGTH)
            .build(),
        ScalarParameterSpecification.builder()
            .name(OUTPUT_START_TIME)
            .type(Type.TIMESTAMP)
            .defaultValue(DEFAULT_OUTPUT_START_TIME)
            .build(),
        ScalarParameterSpecification.builder()
            .name(OUTPUT_INTERVAL)
            .type(Type.INT64)
            .defaultValue(DEFAULT_OUTPUT_INTERVAL)
            .build(),
        ScalarParameterSpecification.builder()
            .name(TIMECOL_PARAMETER_NAME)
            .type(Type.STRING)
            .defaultValue(DEFAULT_TIME_COL)
            .build(),
        ScalarParameterSpecification.builder()
            .name(KEEP_INPUT_PARAMETER_NAME)
            .type(Type.BOOLEAN)
            .defaultValue(DEFAULT_KEEP_INPUT)
            .build(),
        ScalarParameterSpecification.builder()
            .name(OPTIONS_PARAMETER_NAME)
            .type(Type.STRING)
            .defaultValue(DEFAULT_OPTIONS)
            .build());
  }

  @Override
  public TableFunctionAnalysis analyze(Map<String, Argument> arguments) {
    TableArgument targets = (TableArgument) arguments.get(TARGETS_PARAMETER_NAME);
    String modelId = (String) ((ScalarArgument) arguments.get(MODEL_ID_PARAMETER_NAME)).getValue();
    // modelId should never be null or empty
    if (modelId == null || modelId.isEmpty()) {
      throw new SemanticException(
          String.format(QueryMessages.PARAM_SHOULD_NOT_BE_NULL_OR_EMPTY, MODEL_ID_PARAMETER_NAME));
    }

    int outputLength =
        (int) ((ScalarArgument) arguments.get(OUTPUT_LENGTH_PARAMETER_NAME)).getValue();
    if (outputLength <= 0) {
      throw new SemanticException(
          String.format(
              QueryMessages.PARAM_SHOULD_BE_GREATER_THAN_ZERO, OUTPUT_LENGTH_PARAMETER_NAME));
    }

    String timeColumn =
        ((String) ((ScalarArgument) arguments.get(TIMECOL_PARAMETER_NAME)).getValue())
            .toLowerCase(Locale.ENGLISH);
    if (timeColumn.isEmpty()) {
      throw new SemanticException(
          String.format(
              QueryMessages.PARAM_SHOULD_NOT_BE_NULL_OR_EMPTY_DOT, TIMECOL_PARAMETER_NAME));
    }

    long outputInterval = (long) ((ScalarArgument) arguments.get(OUTPUT_INTERVAL)).getValue();
    if (outputInterval < 0) {
      throw new SemanticException(
          String.format(QueryMessages.PARAM_SHOULD_BE_GREATER_THAN_ZERO, OUTPUT_INTERVAL));
    }

    // predicated columns should never contain partition by columns and time column
    Set<String> excludedColumns =
        targets.getPartitionBy().stream()
            .map(s -> s.toLowerCase(Locale.ENGLISH))
            .collect(Collectors.toSet());
    excludedColumns.add(timeColumn);
    int timeColumnIndex =
        findColumnIndex(targets, timeColumn, Collections.singleton(Type.TIMESTAMP));

    // List of required column indexes
    List<Integer> requiredIndexList = new ArrayList<>();
    requiredIndexList.add(timeColumnIndex);
    DescribedSchema.Builder properColumnSchemaBuilder =
        new DescribedSchema.Builder().addField(timeColumn, Type.TIMESTAMP);

    List<Type> targetColumnTypes = new ArrayList<>();
    List<Optional<String>> allInputColumnsName = targets.getFieldNames();
    List<Type> allInputColumnsType = targets.getFieldTypes();

    // predicated columns = all input columns except timecol / partition by columns
    for (int i = 0, size = allInputColumnsName.size(); i < size; i++) {
      Optional<String> fieldName = allInputColumnsName.get(i);
      if (!fieldName.isPresent()
          || excludedColumns.contains(fieldName.get().toLowerCase(Locale.ENGLISH))) {
        continue;
      }

      Type columnType = allInputColumnsType.get(i);
      targetColumnTypes.add(columnType);
      checkType(columnType, fieldName.get());
      requiredIndexList.add(i);
      properColumnSchemaBuilder.addField(fieldName.get(), columnType);
    }

    boolean keepInput =
        (boolean) ((ScalarArgument) arguments.get(KEEP_INPUT_PARAMETER_NAME)).getValue();
    if (keepInput) {
      properColumnSchemaBuilder.addField(IS_INPUT_COLUMN_NAME, Type.BOOLEAN);
    }

    long outputStartTime = (long) ((ScalarArgument) arguments.get(OUTPUT_START_TIME)).getValue();
    String options = (String) ((ScalarArgument) arguments.get(OPTIONS_PARAMETER_NAME)).getValue();

    ForecastTableFunctionHandle functionHandle =
        new ForecastTableFunctionHandle(
            keepInput,
            TableUDFUtils.getTableFunctionAINodeService().getMaxInputLength(),
            modelId,
            parseOptions(options),
            outputLength,
            outputStartTime,
            outputInterval,
            targetColumnTypes);

    // outputColumnSchema
    return TableFunctionAnalysis.builder()
        .properColumnSchema(properColumnSchemaBuilder.build())
        .handle(functionHandle)
        .requiredColumns(TARGETS_PARAMETER_NAME, requiredIndexList)
        .requireRecordSnapshot(false)
        .build();
  }

  @Override
  public TableFunctionHandle createTableFunctionHandle() {
    return new ForecastTableFunctionHandle();
  }

  @Override
  public TableFunctionProcessorProvider getProcessorProvider(
      TableFunctionHandle tableFunctionHandle) {
    return new TableFunctionProcessorProvider() {
      @Override
      public TableFunctionDataProcessor getDataProcessor() {
        return new ForecastDataProcessor((ForecastTableFunctionHandle) tableFunctionHandle);
      }
    };
  }

  protected static class ForecastDataProcessor implements AsyncTableFunctionDataProcessor {

    protected static final TsBlockSerde SERDE = new TsBlockSerde();

    private static final int INFERENCE_RPC_THREADS = inferenceRpcThreads();

    private static int inferenceRpcThreads() {
      String value = System.getProperty("iotdb.ainode.inference_rpc_threads");
      if (value == null) {
        return Math.min(32, Math.max(2, Runtime.getRuntime().availableProcessors()));
      }
      int threads = Integer.parseInt(value);
      if (threads < 1 || threads > 256) {
        throw new IllegalArgumentException(
            String.format(
                QueryMessages
                    .EXCEPTION_IOTDB_AINODE_INFERENCE_RPC_THREADS_MUST_BE_1_256_GOT_ARG_DB381A69,
                threads));
      }
      return threads;
    }

    private static final ListeningExecutorService INFERENCE_EXECUTOR =
        MoreExecutors.listeningDecorator(
            new ThreadPoolExecutor(
                INFERENCE_RPC_THREADS,
                INFERENCE_RPC_THREADS,
                60,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(256),
                new ThreadFactoryBuilder()
                    .setNameFormat("AINode-Inference-%d")
                    .setDaemon(true)
                    .build(),
                new ThreadPoolExecutor.AbortPolicy()));
    private final ForecastCancellation cancellation = new ForecastCancellation();
    private long queryDeadlineMillis = -1L;

    @Override
    public void setQueryDeadline(long deadlineMillis) {
      queryDeadlineMillis = deadlineMillis;
    }

    private void checkCancelled() {
      if (cancellation.isCancelled()
          || Thread.currentThread().isInterrupted()
          || (queryDeadlineMillis > 0 && queryDeadlineMillis <= System.currentTimeMillis())) {
        throw new CancellationException(
            QueryMessages
                .EXCEPTION_FORECAST_QUERY_DEADLINE_EXCEEDED_OR_QUERY_WAS_CANCELLED_AF239C66);
      }
    }

    @Override
    public ListenableFuture<?> finishAsync(
        List<ColumnBuilder> builders, ColumnBuilder passThroughIndexBuilder) {
      return INFERENCE_EXECUTOR.submit(
          () -> {
            checkCancelled();
            finish(builders, passThroughIndexBuilder);
          });
    }

    @Override
    public void beforeDestroy() {
      cancellation.cancel();
    }

    protected final String modelId;
    protected final int outputLength;
    private final long outputStartTime;
    private final long outputInterval;
    private final boolean keepInput;
    protected final Map<String, String> options;
    private final LatestTimeWindow<double[]> inputWindow;
    protected final List<ResultColumnAppender> resultColumnAppenderList;
    protected final TsBlockBuilder inputTsBlockBuilder;

    public ForecastDataProcessor(ForecastTableFunctionHandle functionHandle) {
      this.modelId = functionHandle.modelId;
      this.outputLength = functionHandle.outputLength;
      this.outputStartTime = functionHandle.outputStartTime;
      this.outputInterval = functionHandle.outputInterval;
      this.keepInput = functionHandle.keepInput;
      this.options = functionHandle.options;
      this.inputWindow = new LatestTimeWindow<>(functionHandle.maxInputLength, "Table FORECAST");
      this.resultColumnAppenderList = new ArrayList<>(functionHandle.targetColumntypes.size());
      List<TSDataType> tsDataTypeList = new ArrayList<>(functionHandle.targetColumntypes.size());
      for (Type type : functionHandle.targetColumntypes) {
        resultColumnAppenderList.add(createResultColumnAppender(type));
        // ainode currently only accept double input
        tsDataTypeList.add(TSDataType.DOUBLE);
      }
      this.inputTsBlockBuilder = new TsBlockBuilder(tsDataTypeList);
    }

    @Override
    public void process(
        Record input,
        List<ColumnBuilder> properColumnBuilders,
        ColumnBuilder passThroughIndexBuilder) {

      if (keepInput) {
        int columnSize = properColumnBuilders.size();

        // time column, will never be null
        if (input.isNull(0)) {
          throw new IoTDBRuntimeException(
              QueryMessages.TIME_COLUMN_SHOULD_NOT_BE_NULL,
              TSStatusCode.SEMANTIC_ERROR.getStatusCode());
        }
        properColumnBuilders.get(0).writeLong(input.getLong(0));

        // predicated columns
        for (int i = 1, size = columnSize - 1; i < size; i++) {
          resultColumnAppenderList.get(i - 1).append(input, i, properColumnBuilders.get(i));
        }

        // is_input column
        properColumnBuilders.get(columnSize - 1).writeBoolean(true);
      }

      inputWindow.add(
          input.getLong(0),
          () -> {
            double[] values = new double[resultColumnAppenderList.size()];
            for (int column = 0; column < values.length; column++) {
              int inputIndex = column + 1;
              values[column] =
                  input.isNull(inputIndex)
                      ? Double.NaN
                      : resultColumnAppenderList.get(column).getDouble(input, inputIndex);
            }
            return values;
          });
    }

    @Override
    public void finish(
        List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {

      int columnSize = properColumnBuilders.size();

      List<Sample<double[]>> samples = inputWindow.drainInTimeOrder();
      if (samples.isEmpty()) {
        return;
      }
      int inputLength = samples.size();
      long inputStartTime = samples.get(0).getTime();
      long inputEndTime = samples.get(inputLength - 1).getTime();
      long interval =
          calculateForecastInterval(inputStartTime, inputEndTime, inputLength, outputInterval);
      long outputTime = calculateForecastStartTime(inputEndTime, outputStartTime, interval);
      if (outputTime <= inputEndTime) {
        throw new SemanticException(
            String.format(
                QueryMessages.OUTPUT_START_TIME_SHOULD_BE_GREATER,
                OUTPUT_START_TIME,
                inputEndTime,
                outputTime));
      }
      for (int i = 0; i < outputLength; i++) {
        properColumnBuilders.get(0).writeLong(calculateForecastOutputTime(outputTime, interval, i));
      }

      // predicated columns
      for (Sample<double[]> sample : samples) {
        inputTsBlockBuilder.getTimeColumnBuilder().writeLong(sample.getTime());
        double[] values = sample.getValue();
        for (int column = 0; column < values.length; column++) {
          inputTsBlockBuilder.getColumnBuilder(column).writeDouble(values[column]);
        }
        inputTsBlockBuilder.declarePosition();
      }
      TsBlock predicatedResult = forecast(inputTsBlockBuilder.build());
      if (predicatedResult.getPositionCount() != outputLength) {
        throw new IoTDBRuntimeException(
            String.format(
                QueryMessages.MODEL_OUTPUT_LENGTH_MISMATCH,
                modelId,
                predicatedResult.getPositionCount(),
                outputLength),
            TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
      }

      // construct result column
      for (int columnIndex = 1, size = predicatedResult.getValueColumnCount();
          columnIndex <= size;
          columnIndex++) {
        Column column = predicatedResult.getColumn(columnIndex - 1);
        ColumnBuilder builder = properColumnBuilders.get(columnIndex);
        ResultColumnAppender appender = resultColumnAppenderList.get(columnIndex - 1);
        for (int row = 0; row < outputLength; row++) {
          if (column.isNull(row)) {
            builder.appendNull();
          } else {
            // convert double to real type
            appender.writeDouble(column.getDouble(row), builder);
          }
        }
      }

      // is_input column if keep_input is true
      if (keepInput) {
        for (int i = 0; i < outputLength; i++) {
          properColumnBuilders.get(columnSize - 1).writeBoolean(false);
        }
      }
    }

    private TsBlock forecast(TsBlock inputData) {
      TForecastResp resp;
      try {
        resp =
            invokeForecast(
                new TForecastReq(modelId, SERDE.serialize(inputData), outputLength)
                    .setOptions(options));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }

      if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        String message =
            String.format(QueryMessages.FORECAST_EXECUTION_ERROR, resp.getStatus().getMessage());
        throw new IoTDBRuntimeException(message, resp.getStatus().getCode());
      }

      TsBlock res = SERDE.deserialize(resp.forecastResult.get(0));
      if (res.getValueColumnCount() != inputData.getValueColumnCount()) {
        throw new IoTDBRuntimeException(
            String.format(
                QueryMessages.MODEL_OUTPUT_COLUMN_MISMATCH,
                modelId,
                res.getValueColumnCount(),
                inputData.getValueColumnCount()),
            TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
      }
      return res;
    }

    TForecastResp invokeForecast(TForecastReq request) {
      return TableUDFUtils.getTableFunctionAINodeService()
          .forecast(request, queryDeadlineMillis, cancellation);
    }
  }
}
