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
import org.apache.iotdb.commons.queryengine.plan.relational.utils.ResultColumnAppender;
import org.apache.iotdb.commons.queryengine.plan.udf.LatestTimeWindow;
import org.apache.iotdb.commons.queryengine.plan.udf.LatestTimeWindow.Sample;
import org.apache.iotdb.commons.queryengine.plan.udf.TableUDFUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.udf.api.exception.UDFException;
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
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.queryengine.plan.relational.utils.ResultColumnAppender.createResultColumnAppender;
import static org.apache.iotdb.commons.udf.builtin.relational.tvf.WindowTVFUtils.findColumnIndex;

public class ClassifyTableFunction implements TableFunction {

  public static class ClassifyTableFunctionHandle implements TableFunctionHandle {
    String modelId;
    int maxInputLength;
    List<Type> inputColumnTypes;

    public ClassifyTableFunctionHandle() {}

    public ClassifyTableFunctionHandle(
        String modelId, int maxInputLength, List<Type> inputColumnTypes) {
      this.modelId = modelId;
      this.maxInputLength = maxInputLength;
      this.inputColumnTypes = inputColumnTypes;
    }

    @Override
    public byte[] serialize() {
      try (PublicBAOS publicBAOS = new PublicBAOS();
          DataOutputStream outputStream = new DataOutputStream(publicBAOS)) {
        ReadWriteIOUtils.write(modelId, outputStream);
        ReadWriteIOUtils.write(maxInputLength, outputStream);
        ReadWriteIOUtils.write(inputColumnTypes.size(), outputStream);
        for (Type type : inputColumnTypes) {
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
      int size = ReadWriteIOUtils.readInt(buffer);
      this.inputColumnTypes = new ArrayList<>(size);
      for (int i = 0; i < size; i++) {
        inputColumnTypes.add(Type.valueOf(ReadWriteIOUtils.readByte(buffer)));
      }
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;
      ClassifyTableFunctionHandle that = (ClassifyTableFunctionHandle) o;
      return maxInputLength == that.maxInputLength
          && Objects.equals(modelId, that.modelId)
          && Objects.equals(inputColumnTypes, that.inputColumnTypes);
    }

    @Override
    public int hashCode() {
      return Objects.hash(modelId, maxInputLength, inputColumnTypes);
    }
  }

  private static final String INPUT_PARAMETER_NAME = "INPUT";
  private static final String MODEL_ID_PARAMETER_NAME = "MODEL_ID";
  public static final String TIMECOL_PARAMETER_NAME = "TIMECOL";
  private static final String DEFAULT_TIME_COL = "time";
  private static final String DEFAULT_OUTPUT_COLUMN_NAME = "category";

  private static final Set<Type> ALLOWED_INPUT_TYPES = new HashSet<>();

  static {
    ALLOWED_INPUT_TYPES.add(Type.INT32);
    ALLOWED_INPUT_TYPES.add(Type.INT64);
    ALLOWED_INPUT_TYPES.add(Type.FLOAT);
    ALLOWED_INPUT_TYPES.add(Type.DOUBLE);
  }

  @Override
  public List<ParameterSpecification> getArgumentsSpecifications() {
    return Arrays.asList(
        TableParameterSpecification.builder().name(INPUT_PARAMETER_NAME).setSemantics().build(),
        ScalarParameterSpecification.builder()
            .name(MODEL_ID_PARAMETER_NAME)
            .type(Type.STRING)
            .build(),
        ScalarParameterSpecification.builder()
            .name(TIMECOL_PARAMETER_NAME)
            .type(Type.STRING)
            .defaultValue(DEFAULT_TIME_COL)
            .build());
  }

  @Override
  public TableFunctionAnalysis analyze(Map<String, Argument> arguments) throws UDFException {
    TableArgument input = (TableArgument) arguments.get(INPUT_PARAMETER_NAME);
    String modelId = (String) ((ScalarArgument) arguments.get(MODEL_ID_PARAMETER_NAME)).getValue();
    // modelId should never be null or empty
    if (modelId == null || modelId.isEmpty()) {
      throw new SemanticException(
          String.format(QueryMessages.PARAM_SHOULD_NOT_BE_NULL_OR_EMPTY, MODEL_ID_PARAMETER_NAME));
    }

    String timeColumn =
        ((String) ((ScalarArgument) arguments.get(TIMECOL_PARAMETER_NAME)).getValue())
            .toLowerCase(Locale.ENGLISH);

    if (timeColumn.isEmpty()) {
      throw new SemanticException(
          String.format(
              QueryMessages.PARAM_SHOULD_NOT_BE_NULL_OR_EMPTY_DOT, TIMECOL_PARAMETER_NAME));
    }

    // predicated columns should never contain partition by columns and time column
    Set<String> excludedColumns =
        input.getPartitionBy().stream()
            .map(s -> s.toLowerCase(Locale.ENGLISH))
            .collect(Collectors.toSet());
    excludedColumns.add(timeColumn);
    int timeColumnIndex = findColumnIndex(input, timeColumn, Collections.singleton(Type.TIMESTAMP));

    // List of required column indexes
    List<Integer> requiredIndexList = new ArrayList<>();
    requiredIndexList.add(timeColumnIndex);
    DescribedSchema.Builder properColumnSchemaBuilder =
        new DescribedSchema.Builder().addField(timeColumn, Type.TIMESTAMP);

    List<Type> inputColumnTypes = new ArrayList<>();
    List<Optional<String>> allInputColumnsName = input.getFieldNames();
    List<Type> allInputColumnsType = input.getFieldTypes();

    for (int i = 0, size = allInputColumnsName.size(); i < size; i++) {
      Optional<String> fieldName = allInputColumnsName.get(i);
      // All input value columns are required for model forecasting
      if (!fieldName.isPresent()
          || !excludedColumns.contains(fieldName.get().toLowerCase(Locale.ENGLISH))) {
        Type columnType = allInputColumnsType.get(i);
        checkType(columnType, fieldName.orElse(""));
        inputColumnTypes.add(columnType);
        requiredIndexList.add(i);
      }
    }
    properColumnSchemaBuilder.addField(DEFAULT_OUTPUT_COLUMN_NAME, Type.INT32);

    ClassifyTableFunctionHandle functionHandle =
        new ClassifyTableFunctionHandle(
            modelId,
            TableUDFUtils.getTableFunctionAINodeService().getMaxInputLength(),
            inputColumnTypes);

    // outputColumnSchema
    return TableFunctionAnalysis.builder()
        .properColumnSchema(properColumnSchemaBuilder.build())
        .handle(functionHandle)
        .requiredColumns(INPUT_PARAMETER_NAME, requiredIndexList)
        .requireRecordSnapshot(false)
        .build();
  }

  // only allow for INT32, INT64, FLOAT, DOUBLE
  private void checkType(Type type, String columnName) {
    if (!ALLOWED_INPUT_TYPES.contains(type)) {
      throw new SemanticException(
          String.format(QueryMessages.COLUMN_TYPE_NOT_ALLOWED, columnName, type));
    }
  }

  @Override
  public TableFunctionHandle createTableFunctionHandle() {
    return new ClassifyTableFunctionHandle();
  }

  @Override
  public TableFunctionProcessorProvider getProcessorProvider(
      TableFunctionHandle tableFunctionHandle) {
    return new TableFunctionProcessorProvider() {
      @Override
      public TableFunctionDataProcessor getDataProcessor() {
        return new ClassifyDataProcessor((ClassifyTableFunctionHandle) tableFunctionHandle);
      }
    };
  }

  static class ClassifyDataProcessor implements TableFunctionDataProcessor {

    private static final TsBlockSerde SERDE = new TsBlockSerde();

    private final String modelId;
    private final LatestTimeWindow<double[]> inputWindow;
    private final TsBlockBuilder inputTsBlockBuilder;
    private final List<ResultColumnAppender> inputColumnAppenderList;
    private final List<ResultColumnAppender> resultColumnAppenderList;

    public ClassifyDataProcessor(ClassifyTableFunctionHandle functionHandle) {
      this.modelId = functionHandle.modelId;
      this.inputWindow = new LatestTimeWindow<>(functionHandle.maxInputLength, "Table CLASSIFY");
      List<TSDataType> inputTsDataTypeList =
          new ArrayList<>(functionHandle.inputColumnTypes.size());
      this.inputColumnAppenderList = new ArrayList<>(functionHandle.inputColumnTypes.size());
      for (Type type : functionHandle.inputColumnTypes) {
        // AINode currently only accept double input
        inputTsDataTypeList.add(TSDataType.DOUBLE);
        inputColumnAppenderList.add(createResultColumnAppender(type));
      }
      this.inputTsBlockBuilder = new TsBlockBuilder(inputTsDataTypeList);
      this.resultColumnAppenderList = new ArrayList<>(1);
      this.resultColumnAppenderList.add(createResultColumnAppender(Type.INT32));
    }

    @Override
    public void process(
        Record input,
        List<ColumnBuilder> properColumnBuilders,
        ColumnBuilder passThroughIndexBuilder) {
      inputWindow.add(
          input.getLong(0),
          () -> {
            double[] values = new double[inputColumnAppenderList.size()];
            for (int column = 0; column < values.length; column++) {
              int inputIndex = column + 1;
              values[column] =
                  input.isNull(inputIndex)
                      ? 0.0
                      : inputColumnAppenderList.get(column).getDouble(input, inputIndex);
            }
            return values;
          });
    }

    @Override
    public void finish(
        List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {

      List<Sample<double[]>> samples = inputWindow.drainInTimeOrder();
      if (samples.isEmpty()) {
        return;
      }
      int outputLength = samples.size();
      for (Sample<double[]> sample : samples) {
        properColumnBuilders.get(0).writeLong(sample.getTime());
        inputTsBlockBuilder.getTimeColumnBuilder().writeLong(sample.getTime());
        double[] values = sample.getValue();
        for (int column = 0; column < values.length; column++) {
          inputTsBlockBuilder.getColumnBuilder(column).writeDouble(values[column]);
        }
        inputTsBlockBuilder.declarePosition();
      }

      // predicated columns
      TsBlock predicatedResult = classify(inputTsBlockBuilder.build(), outputLength);
      if (predicatedResult.getPositionCount() != outputLength) {
        throw new IoTDBRuntimeException(
            String.format(
                QueryMessages.MODEL_OUTPUT_LENGTH_MISMATCH,
                modelId,
                predicatedResult.getPositionCount(),
                outputLength),
            TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
      }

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
    }

    private TsBlock classify(TsBlock inputData, int outputLength) {
      TForecastResp resp;
      try {
        resp = invokeForecast(new TForecastReq(modelId, SERDE.serialize(inputData), outputLength));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }

      if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        String message =
            String.format(QueryMessages.CLASSIFY_EXECUTION_ERROR, resp.getStatus().getMessage());
        throw new IoTDBRuntimeException(message, resp.getStatus().getCode());
      }
      return SERDE.deserialize(resp.forecastResult.get(0));
    }

    TForecastResp invokeForecast(TForecastReq request) {
      return TableUDFUtils.getTableFunctionAINodeService().forecast(request);
    }
  }
}
