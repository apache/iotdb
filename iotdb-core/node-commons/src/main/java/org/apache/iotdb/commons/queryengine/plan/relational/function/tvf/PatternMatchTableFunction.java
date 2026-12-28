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

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.QetchAlgorithm;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.MatchState;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.RegexMatchState;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.model.Section;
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

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.tsfile.block.column.ColumnBuilder;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.commons.udf.builtin.relational.tvf.WindowTVFUtils.findColumnIndex;

public class PatternMatchTableFunction implements TableFunction {
  private static final String TBL_PARAM = "DATA";
  private static final String TIME_COLUMN = "TIME_COL";
  private static final String DATA_COLUMN = "DATA_COL";
  private static final String PATTERN_PARAM = "PATTERN";
  private static final String SMOOTH_PARAM = "SMOOTH";
  private static final String THRESHOLD_PARAM = "THRESHOLD";
  private static final String WIDTH_PARAM = "WIDTH";
  private static final String HEIGHT_PARAM = "HEIGHT";
  private static final String SMOOTH_ON_PATTERN = "SMOOTH_ON_PATTERN";

  @Override
  public List<ParameterSpecification> getArgumentsSpecifications() {
    return Arrays.asList(
        TableParameterSpecification.builder().name(TBL_PARAM).passThroughColumns().build(),
        ScalarParameterSpecification.builder()
            .name(TIME_COLUMN)
            .type(Type.STRING)
            .defaultValue("time")
            .build(),
        ScalarParameterSpecification.builder().name(DATA_COLUMN).type(Type.STRING).build(),
        ScalarParameterSpecification.builder().name(PATTERN_PARAM).type(Type.STRING).build(),
        ScalarParameterSpecification.builder().name(SMOOTH_PARAM).type(Type.DOUBLE).build(),
        ScalarParameterSpecification.builder().name(THRESHOLD_PARAM).type(Type.DOUBLE).build(),
        ScalarParameterSpecification.builder()
            .name(WIDTH_PARAM)
            .type(Type.DOUBLE)
            .defaultValue(Double.MAX_VALUE)
            .build(),
        ScalarParameterSpecification.builder()
            .name(HEIGHT_PARAM)
            .type(Type.DOUBLE)
            .defaultValue(Double.MAX_VALUE)
            .build(),
        ScalarParameterSpecification.builder()
            .name(SMOOTH_ON_PATTERN)
            .type(Type.BOOLEAN)
            .defaultValue(false)
            .build());
  }

  @Override
  public TableFunctionAnalysis analyze(Map<String, Argument> arguments) throws UDFException {
    // calc the index of the column
    TableArgument tableArgument = (TableArgument) arguments.get(TBL_PARAM);
    String expectedTimeName = (String) ((ScalarArgument) arguments.get(TIME_COLUMN)).getValue();
    String expectedDataName = (String) ((ScalarArgument) arguments.get(DATA_COLUMN)).getValue();
    int requiredTimeIndex =
        findColumnIndex(tableArgument, expectedTimeName, ImmutableSet.of(Type.TIMESTAMP));
    int requiredDataIndex =
        findColumnIndex(
            tableArgument,
            expectedDataName,
            ImmutableSet.of(Type.INT32, Type.INT64, Type.FLOAT, Type.DOUBLE, Type.VARIANT));

    Double smoothValue = (Double) ((ScalarArgument) arguments.get(SMOOTH_PARAM)).getValue();
    Double thresholdValue = (Double) ((ScalarArgument) arguments.get(THRESHOLD_PARAM)).getValue();
    Double widthValue = (Double) ((ScalarArgument) arguments.get(WIDTH_PARAM)).getValue();
    Double heightValue = (Double) ((ScalarArgument) arguments.get(HEIGHT_PARAM)).getValue();
    if (smoothValue < 0) {
      throw new UDFException(String.format(QueryMessages.SMOOTH_MUST_BE_NON_NEGATIVE, smoothValue));
    }
    if (thresholdValue < 0) {
      throw new UDFException(
          String.format(QueryMessages.THRESHOLD_MUST_BE_NON_NEGATIVE, thresholdValue));
    }
    if (widthValue < 0) {
      throw new UDFException(String.format(QueryMessages.WIDTH_MUST_BE_NON_NEGATIVE, widthValue));
    }
    if (heightValue < 0) {
      throw new UDFException(String.format(QueryMessages.HEIGHT_MUST_BE_NON_NEGATIVE, heightValue));
    }

    String pattern = (String) ((ScalarArgument) arguments.get(PATTERN_PARAM)).getValue();
    try {
      QetchAlgorithm.validatePattern(pattern);
    } catch (IllegalArgumentException e) {
      throw new UDFException(e.getMessage(), e);
    }

    // outputColumnSchema description
    DescribedSchema properColumnSchema =
        new DescribedSchema.Builder()
            .addField("match_index", Type.INT32)
            .addField("similarity", Type.DOUBLE)
            .build();

    // this is for transferring the parameters to the processor
    MapTableFunctionHandle handle =
        new MapTableFunctionHandle.Builder()
            .addProperty(PATTERN_PARAM, pattern)
            .addProperty(SMOOTH_PARAM, ((ScalarArgument) arguments.get(SMOOTH_PARAM)).getValue())
            .addProperty(
                THRESHOLD_PARAM, ((ScalarArgument) arguments.get(THRESHOLD_PARAM)).getValue())
            .addProperty(WIDTH_PARAM, ((ScalarArgument) arguments.get(WIDTH_PARAM)).getValue())
            .addProperty(HEIGHT_PARAM, ((ScalarArgument) arguments.get(HEIGHT_PARAM)).getValue())
            .addProperty(
                SMOOTH_ON_PATTERN, ((ScalarArgument) arguments.get(SMOOTH_ON_PATTERN)).getValue())
            .build();

    return TableFunctionAnalysis.builder()
        .properColumnSchema(properColumnSchema)
        .requireRecordSnapshot(false)
        .requiredColumns(
            TBL_PARAM,
            Arrays.asList(requiredTimeIndex, requiredDataIndex)) // the 0th column is time
        .handle(handle)
        .build();
  }

  @Override
  public TableFunctionHandle createTableFunctionHandle() {
    return new MapTableFunctionHandle();
  }

  @Override
  public TableFunctionProcessorProvider getProcessorProvider(
      TableFunctionHandle tableFunctionHandle) {
    String pattern =
        (String) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(PATTERN_PARAM);
    double smoothValue =
        (Double) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(SMOOTH_PARAM);
    double threshold =
        (Double) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(THRESHOLD_PARAM);
    double widthLimit =
        (Double) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(WIDTH_PARAM);
    double heightLimit =
        (Double) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(HEIGHT_PARAM);
    boolean isPatternFromOrigin =
        (Boolean) ((MapTableFunctionHandle) tableFunctionHandle).getProperty(SMOOTH_ON_PATTERN);

    // Compile the immutable pattern automaton once per query and share it across all partitions.
    QetchAlgorithm.CompiledPattern compiledPattern =
        QetchAlgorithm.compilePattern(pattern, isPatternFromOrigin, smoothValue);

    return new TableFunctionProcessorProvider() {
      @Override
      public TableFunctionDataProcessor getDataProcessor() {
        // Matching state and pass-through row indexes belong to one input partition.
        QetchAlgorithm qetchAlgorithm = new QetchAlgorithm(compiledPattern);
        qetchAlgorithm.setThreshold(threshold);
        qetchAlgorithm.setSmoothValue(smoothValue);
        qetchAlgorithm.setHeightLimit(heightLimit);
        qetchAlgorithm.setWidthLimit(widthLimit);
        qetchAlgorithm.setIsPatternFromOrigin(isPatternFromOrigin);
        return new ShapeMatchDataProcessor(qetchAlgorithm);
      }
    };
  }

  private static class ShapeMatchDataProcessor
      implements TableFunctionDataProcessor, PassThroughWatermarkProvider {

    private final QetchAlgorithm qetchAlgorithm;

    public ShapeMatchDataProcessor(QetchAlgorithm qetchAlgorithm) {
      this.qetchAlgorithm = qetchAlgorithm;
    }

    @Override
    public long getMinRetainedPassThroughIndex() {
      return qetchAlgorithm.getMinRetainedPointIndex();
    }

    @Override
    public void process(
        Record input,
        List<ColumnBuilder> properColumnBuilders,
        ColumnBuilder passThroughIndexBuilder) {
      // Advance the partition-relative row index even for NULL rows so pass-through indices stay
      // aligned with PartitionCache.
      long rowIndex = qetchAlgorithm.nextPointIndex();
      if (input.isNull(0) || input.isNull(1)) {
        return;
      }

      double time = input.getLong(0);
      double value = input.getDouble(1);

      qetchAlgorithm.addPoint(time, value, rowIndex);
      if (qetchAlgorithm.hasMatchResult()) {
        outputWindow(properColumnBuilders, passThroughIndexBuilder);
      }
      if (qetchAlgorithm.hasRegexMatchResult()) {
        outputWindowRegex(properColumnBuilders, passThroughIndexBuilder);
      }
    }

    @Override
    public void finish(
        List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {
      qetchAlgorithm.closeNowDataSegment();
      if (qetchAlgorithm.hasMatchResult()) {
        outputWindow(properColumnBuilders, passThroughIndexBuilder);
      }
      if (qetchAlgorithm.hasRegexMatchResult()) {
        outputWindowRegex(properColumnBuilders, passThroughIndexBuilder);
      }
    }

    private void outputWindow(
        List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {
      ColumnBuilder matchIndexBuilder = properColumnBuilders.get(0);
      ColumnBuilder similarityBuilder = properColumnBuilders.get(1);
      do {
        MatchState matchResult = qetchAlgorithm.getMatchResult();
        int matchResultID = qetchAlgorithm.getMatchResultID();
        double matchValue = matchResult.getMatchValue();
        List<Section> dataSectionList = matchResult.getDataSectionList();
        for (int i = 0; i < dataSectionList.size(); i++) {
          Section section = dataSectionList.get(i);
          int count = section.getPointCount();
          for (int j = i == 0 ? 0 : 1; j < count; j++) {
            passThroughIndexBuilder.writeLong(section.getPointIndex(j));
            matchIndexBuilder.writeInt(matchResultID);
            similarityBuilder.writeDouble(matchValue);
          }
        }
        qetchAlgorithm.matchResultClear();
      } while (qetchAlgorithm.checkNextMatchResult());
    }

    private void outputWindowRegex(
        List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {
      ColumnBuilder matchIndexBuilder = properColumnBuilders.get(0);
      ColumnBuilder similarityBuilder = properColumnBuilders.get(1);
      do {
        RegexMatchState matchResult = qetchAlgorithm.getRegexMatchResult();
        List<Section> dataSectionList = matchResult.getDataSectionList();
        for (RegexMatchState.MatchRecord record : matchResult.getMatchResult()) {
          int matchResultID = qetchAlgorithm.getMatchResultID();
          int dataSectionIndex = record.getDataSectionIndex();
          double matchValue = record.getMatchValue();
          for (int i = 0; i <= dataSectionIndex; i++) {
            Section section = dataSectionList.get(i);
            int count = section.getPointCount();
            for (int j = i == 0 ? 0 : 1; j < count; j++) {
              passThroughIndexBuilder.writeLong(section.getPointIndex(j));
              matchIndexBuilder.writeInt(matchResultID);
              similarityBuilder.writeDouble(matchValue);
            }
          }
        }
        qetchAlgorithm.matchResultClear();
      } while (qetchAlgorithm.checkNextRegexMatchResult());
    }
  }
}
