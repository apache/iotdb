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

package org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.udf.utils.UDFDataTypeTransformer;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.relational.function.DataNodeTableBuiltinTableFunction;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.AlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.NonAlignedDeviceEntry;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.DescribedSchema;
import org.apache.iotdb.udf.api.relational.table.specification.ParameterSpecification;
import org.apache.iotdb.udf.api.relational.table.specification.ScalarParameterSpecification;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.ITimeSeriesMetadata;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.utils.Binary;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.iotdb.commons.conf.IoTDBConstant.PATH_ROOT;
import static org.apache.iotdb.commons.schema.table.TsTable.TIME_COLUMN_NAME;

/**
 * Reads a single tree device from external TsFiles as a table.
 *
 * <p>{@code read_tree_tsfile(PATHS => '/data/', DEVICE_PATH => 'root.sg.d1', MEASUREMENTS =>
 * 's2,s1')} returns {@code time, s2, s1}. Without MEASUREMENTS, columns are the union of the
 * device's measurements sorted by name. Rows cover the union of selected timestamps, with nulls for
 * missing values. For conflicting points, the larger file version wins, then the later file
 * timestamp, then the lexicographically greater absolute path. Backtick-quoted measurement names
 * may contain commas, dots and literal asterisks.
 *
 * <p>With {@code OUTPUT_FORMAT => 'PAIRED'}, the same selection returns {@code s2_time, s2,
 * s1_time, s1}. Each pair contains the points of its own measurement in ascending time order.
 * Shorter series are padded with null pairs. A row denotes a point ordinal, not a common
 * observation time.
 */
public final class ReadTreeTsFileTableFunction extends ReadTsFileTableFunction {
  private static final String DEVICE_PATH = "DEVICE_PATH";
  private static final String MEASUREMENTS = "MEASUREMENTS";
  private static final String OUTPUT_FORMAT = "OUTPUT_FORMAT";
  private static final String WIDE = "WIDE";
  private static final String PAIRED = "PAIRED";

  @Override
  public List<ParameterSpecification> getArgumentsSpecifications() {
    return List.of(
        ScalarParameterSpecification.builder().name(PATHS_PARAMETER_NAME).type(Type.STRING).build(),
        ScalarParameterSpecification.builder().name(DEVICE_PATH).type(Type.STRING).build(),
        ScalarParameterSpecification.builder()
            .name(MEASUREMENTS)
            .type(Type.STRING)
            .defaultValue("")
            .build(),
        ScalarParameterSpecification.builder()
            .name(OUTPUT_FORMAT)
            .type(Type.STRING)
            .defaultValue(WIDE)
            .build());
  }

  @Override
  public TableFunctionAnalysis analyze(Map<String, Argument> arguments) {
    IDeviceID device = parseDevice(getRequiredStringArgument(arguments, DEVICE_PATH));
    Set<String> requested = parseMeasurements(getOptionalStringArgument(arguments, MEASUREMENTS));
    String format =
        arguments.containsKey(OUTPUT_FORMAT)
            ? getOptionalStringArgument(arguments, OUTPUT_FORMAT)
            : WIDE;
    boolean paired = PAIRED.equalsIgnoreCase(format);
    if (!paired && !WIDE.equalsIgnoreCase(format)) {
      throw new UDFArgumentNotValidException(
          String.format(
              DataNodeQueryMessages.EXCEPTION_OUTPUT_FORMAT_MUST_BE_WIDE_OR_PAIRED_ARG_B136179A,
              format));
    }
    TreeSchemaCollector collector = new TreeSchemaCollector(mppQueryContext, device, requested);
    collector.collect(getTsFilePaths(arguments));

    DescribedSchema.Builder schema = DescribedSchema.builder();
    List<TsTableColumnCategory> categories = new ArrayList<>();
    Set<String> outputNames = new HashSet<>();
    if (!paired) {
      schema.addField(TIME_COLUMN_NAME, Type.TIMESTAMP);
      categories.add(TsTableColumnCategory.TIME);
      outputNames.add(TIME_COLUMN_NAME);
    }
    Map<String, String> measurementNames = new HashMap<>();
    for (String name : requested.isEmpty() ? collector.types.keySet() : requested) {
      TSDataType type = collector.types.get(name);
      if (type == null) {
        throw new UDFArgumentNotValidException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_MEASUREMENT_ARG_WAS_NOT_FOUND_FOR_DEVICE_ARG_IN_THE_SPECIFIED_TSFILES_AF954284,
                name,
                device));
      }
      // SQL column names are case-insensitive, while tree measurement names are case-sensitive.
      String columnName = name.toLowerCase(Locale.ENGLISH);
      String timeName = columnName + "_time";
      if (!outputNames.add(columnName) || (paired && !outputNames.add(timeName))) {
        throw new UDFArgumentNotValidException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_MEASUREMENT_ARG_CONFLICTS_WITH_ANOTHER_OUTPUT_COLUMN_084B3072,
                name));
      }
      measurementNames.put(columnName, name);
      if (paired) {
        // No shared time key: ordering and filtering apply to the assembled rows.
        schema.addField(timeName, Type.TIMESTAMP);
        categories.add(TsTableColumnCategory.FIELD);
      }
      schema.addField(columnName, UDFDataTypeTransformer.transformToUDFDataType(type));
      categories.add(TsTableColumnCategory.FIELD);
    }

    DescribedSchema output = schema.build();
    DeviceEntry entry =
        Boolean.TRUE.equals(collector.aligned)
            ? new AlignedDeviceEntry(device, new Binary[0])
            : new NonAlignedDeviceEntry(device, new Binary[0]);
    Handle handle =
        new Handle(
            collector.getTsFiles().stream().map(File::getAbsolutePath).toList(),
            categories,
            output,
            entry,
            measurementNames,
            paired);
    return TableFunctionAnalysis.builder().properColumnSchema(output).handle(handle).build();
  }

  private static IDeviceID parseDevice(String path) {
    try {
      PartialPath device = new PartialPath(path);
      if (device.getNodeLength() >= 2
          && PATH_ROOT.equals(device.getFirstNode())
          && !device.hasWildcard()) {
        return device.getIDeviceID();
      }
    } catch (IllegalPathException e) {
      // Report the same parameter error for malformed paths and patterns.
    }
    throw new UDFArgumentNotValidException(
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_DEVICE_PATH_MUST_BE_AN_EXACT_DEVICE_PATH_STARTING_WITH_ROOT_ARG_33C5FD2A,
            path));
  }

  private static Set<String> parseMeasurements(String measurements) {
    if (measurements.isEmpty()) {
      return Set.of();
    }
    Set<String> names = new LinkedHashSet<>();
    int start = 0;
    boolean quoted = false;
    for (int i = 0; i <= measurements.length(); i++) {
      if (i < measurements.length()) {
        char c = measurements.charAt(i);
        if (c == TsFileConstant.BACK_QUOTE) {
          // A doubled backtick toggles twice, leaving the quote state unchanged.
          quoted = !quoted;
        }
        if (c != ',' || quoted) {
          continue;
        }
      }
      String name = measurements.substring(start, i).trim();
      if (quoted || name.isEmpty()) {
        throw invalidMeasurements(measurements);
      }
      if (name.indexOf(TsFileConstant.BACK_QUOTE) >= 0) {
        try {
          name = PathUtils.checkAndReturnSingleMeasurement(name);
        } catch (IllegalPathException e) {
          throw invalidMeasurements(measurements);
        }
      } else if (name.contains("*") || name.contains(".")) {
        throw invalidMeasurements(measurements);
      }
      if (!names.add(name)) {
        throw invalidMeasurements(measurements);
      }
      start = i + 1;
    }
    return names;
  }

  private static UDFArgumentNotValidException invalidMeasurements(String measurements) {
    return new UDFArgumentNotValidException(
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_MEASUREMENTS_MUST_CONTAIN_DISTINCT_MEASUREMENT_NAMES_WITHOUT_WILDCARDS_ARG_F8B3CD30,
            measurements));
  }

  public static final class Handle extends ReadTsFileTableFunctionHandle {
    private final DeviceEntry device;
    private final boolean paired;
    private final Map<String, String> measurementNames;

    private Handle(
        List<String> paths,
        List<TsTableColumnCategory> categories,
        DescribedSchema output,
        DeviceEntry device,
        Map<String, String> measurementNames,
        boolean paired) {
      super(
          DataNodeTableBuiltinTableFunction.READ_TREE_TSFILE.getFunctionName(),
          paths,
          categories,
          output,
          DEVICE_TASK_BUCKET_TARGET_SIZE_IN_BYTES);
      this.device = device;
      this.paired = paired;
      this.measurementNames = Map.copyOf(measurementNames);
    }

    public boolean isPaired() {
      return paired;
    }

    public DeviceEntry getDevice() {
      return device;
    }

    public Map<String, String> getMeasurementNames() {
      return measurementNames;
    }
  }

  private static final class TreeSchemaCollector
      extends AbstractTsFileSchemaCollector<List<TimeseriesMetadata>> {
    private final IDeviceID device;
    private final Set<String> requested;
    private final Map<String, TSDataType> types = new TreeMap<>();
    private Boolean aligned;

    private TreeSchemaCollector(MPPQueryContext context, IDeviceID device, Set<String> requested) {
      super(context);
      this.device = device;
      this.requested = requested;
    }

    @Override
    List<TimeseriesMetadata> readSchema(File file, TsFileSequenceReader reader) {
      try {
        List<TimeseriesMetadata> result = new ArrayList<>();
        if (requested.isEmpty()) {
          for (TimeseriesMetadata series :
              reader.getDeviceTimeseriesMetadataWithoutChunkMetadata(device)) {
            if (!series.getMeasurementId().isEmpty()) {
              result.add(series);
            }
          }
        } else {
          // Use the device and measurement indexes. Aligned values share a single time column.
          for (ITimeSeriesMetadata series :
              reader.readITimeseriesMetadata(device, requested, null, true)) {
            if (series instanceof AbstractAlignedTimeSeriesMetadata vector) {
              result.addAll(vector.getValueTimeseriesMetadataList());
            } else {
              result.add((TimeseriesMetadata) series);
            }
          }
        }
        return result.isEmpty() ? null : result;
      } catch (IOException | RuntimeException e) {
        UDFArgumentNotValidException failure =
            new UDFArgumentNotValidException(
                String.format(
                    DataNodeQueryMessages
                        .EXCEPTION_FAILED_TO_READ_TIMESERIES_METADATA_FROM_TSFILE_ARG_B07568F8,
                    file));
        failure.initCause(e);
        throw failure;
      }
    }

    @Override
    void merge(List<TimeseriesMetadata> schema) {
      for (TimeseriesMetadata series : schema) {
        boolean isAligned =
            (series.getTimeSeriesMetadataType() & TsFileConstant.VALUE_COLUMN_MASK) != 0;
        if (aligned != null && aligned != isAligned) {
          throw new UDFArgumentNotValidException(
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_DEVICE_ARG_HAS_INCONSISTENT_ALIGNMENT_ACROSS_TSFILES_03524F6A,
                  device));
        }
        aligned = isAligned;
        String name = series.getMeasurementId();
        TSDataType previous = types.putIfAbsent(name, series.getTsDataType());
        if (previous != null && previous != series.getTsDataType()) {
          throw new UDFArgumentNotValidException(
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_TIMESERIES_ARG_ARG_HAS_CONFLICTING_DATA_TYPES_ACROSS_TSFILES_ARG_AND_ARG_43DC5AE0,
                  device,
                  name,
                  previous,
                  series.getTsDataType()));
        }
      }
    }

    @Override
    String noMatchingFilesMessage() {
      return String.format(
          DataNodeQueryMessages
              .EXCEPTION_NO_MATCHING_MEASUREMENTS_FOUND_FOR_DEVICE_ARG_IN_THE_SPECIFIED_TSFILES_5B66212E,
          device);
    }
  }
}
