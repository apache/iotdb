/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.pipe.receiver.transform.statement;

import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.receiver.transform.converter.ArrayConverter;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.utils.TypeServices;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.BitSet;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;

public class PipeConvertedInsertTabletStatement extends InsertTabletStatement {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PipeConvertedInsertTabletStatement.class);

  public PipeConvertedInsertTabletStatement(
      final InsertTabletStatement insertTabletStatement, boolean isCopyMeasurement) {
    super();
    // Statement
    isDebug = insertTabletStatement.isDebug();
    // InsertBaseStatement
    devicePath = insertTabletStatement.getDevicePath();
    isAligned = insertTabletStatement.isAligned();
    columnCategories = insertTabletStatement.getColumnCategories();
    tagColumnIndices = insertTabletStatement.getTagColumnIndices();
    attrColumnIndices = insertTabletStatement.getAttrColumnIndices();
    writeToTable = insertTabletStatement.isWriteToTable();
    databaseName = insertTabletStatement.getDatabaseName().orElse(null);
    // InsertTabletStatement
    times = insertTabletStatement.getTimes();
    nullBitMaps = insertTabletStatement.getBitMaps();
    columns = insertTabletStatement.getColumns();
    deviceIDs = insertTabletStatement.getRawTableDeviceIDs();
    singleDevice = insertTabletStatement.isSingleDevice();
    rowCount = insertTabletStatement.getRowCount();

    // To ensure that the measurement remains unchanged during the WAL writing process, the array
    // needs to be copied before the failed Measurement mark can be deleted.
    if (isCopyMeasurement) {
      final MeasurementSchema[] measurementSchemas = insertTabletStatement.getMeasurementSchemas();
      if (measurementSchemas != null) {
        this.measurementSchemas = Arrays.copyOf(measurementSchemas, measurementSchemas.length);
      }

      final String[] measurements = insertTabletStatement.getMeasurements();
      if (measurements != null) {
        this.measurements = Arrays.copyOf(measurements, measurements.length);
      }

      final TSDataType[] dataTypes = insertTabletStatement.getDataTypes();
      if (dataTypes != null) {
        this.dataTypes = Arrays.copyOf(dataTypes, dataTypes.length);
      }

      final Map<Integer, FailedMeasurementInfo> failedMeasurementIndex2Info =
          insertTabletStatement.getFailedMeasurementInfoMap();
      if (failedMeasurementIndex2Info != null) {
        this.failedMeasurementIndex2Info = new HashMap<>(failedMeasurementIndex2Info);
      }
    } else {
      this.measurementSchemas = insertTabletStatement.getMeasurementSchemas();
      this.measurements = insertTabletStatement.getMeasurements();
      this.dataTypes = insertTabletStatement.getDataTypes();
      this.failedMeasurementIndex2Info = insertTabletStatement.getFailedMeasurementInfoMap();
    }

    removeAllFailedMeasurementMarks();
  }

  public PipeConvertedInsertTabletStatement(final InsertTabletStatement insertTabletStatement) {
    this(insertTabletStatement, true);
  }

  @Override
  protected boolean checkAndCastDataType(int columnIndex, TSDataType dataType) {
    if (!isValidColumnForTypeConversion(columnIndex, dataType)) {
      return false;
    }
    if (LOGGER.isInfoEnabled()) {
      PipeLogger.log(
          LOGGER::info,
          DataNodePipeMessages.PIPE_INSERTING_TABLET_CASTING_TYPE_FROM,
          dataTypes[columnIndex],
          dataType);
    }
    if (dataType == TSDataType.VARIANT) {
      return convertToVariantColumn(columnIndex);
    }
    if (dataTypes[columnIndex] == TSDataType.VARIANT) {
      return convertVariantColumn(columnIndex, dataType);
    }
    columns[columnIndex] =
        ArrayConverter.convert(dataTypes[columnIndex], dataType, columns[columnIndex]);
    dataTypes[columnIndex] = dataType;
    return true;
  }

  private boolean convertToVariantColumn(final int columnIndex) {
    if (dataTypes[columnIndex] == TSDataType.OBJECT) {
      return false;
    }

    final Type sourceType = Type.fromTsDataType(dataTypes[columnIndex]);
    final Object sourceValues = columns[columnIndex];
    final VariantArray targetValues = new VariantArray(rowCount);
    final BitMap nullMarks =
        nullBitMaps != null && columnIndex < nullBitMaps.length ? nullBitMaps[columnIndex] : null;

    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
      if (nullMarks != null && nullMarks.isMarked(rowIndex)) {
        targetValues.clear(rowIndex);
      } else if (dataTypes[columnIndex] == TSDataType.DATE) {
        targetValues.setValue(
            rowIndex, new TsPrimitiveType.TsInt(((int[]) sourceValues)[rowIndex], TSDataType.DATE));
      } else {
        targetValues.setValue(
            rowIndex, sourceType.getValueAsTsPrimitiveType(sourceValues, rowIndex));
      }
    }

    columns[columnIndex] = targetValues;
    dataTypes[columnIndex] = TSDataType.VARIANT;
    return true;
  }

  private boolean convertVariantColumn(final int columnIndex, final TSDataType targetDataType) {
    if (!(columns[columnIndex] instanceof VariantArray)) {
      return false;
    }
    if (!isSupportedVariantDataType(targetDataType)) {
      return false;
    }

    final VariantArray sourceValues = (VariantArray) columns[columnIndex];
    final Map<TSDataType, BitSet> rowsByType = new EnumMap<>(TSDataType.class);
    BitMap nullMarks =
        nullBitMaps != null && columnIndex < nullBitMaps.length ? nullBitMaps[columnIndex] : null;
    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
      if ((nullMarks != null && nullMarks.isMarked(rowIndex)) || sourceValues.isVacant(rowIndex)) {
        if (nullMarks == null) {
          if (nullBitMaps == null) {
            nullBitMaps = new BitMap[columns.length];
          } else if (columnIndex >= nullBitMaps.length) {
            nullBitMaps = Arrays.copyOf(nullBitMaps, columns.length);
          }
          nullMarks = nullBitMaps[columnIndex] = new BitMap(rowCount);
        }
        nullMarks.mark(rowIndex);
        continue;
      }

      final TSDataType sourceDataType = sourceValues.getValueType(rowIndex);
      if (sourceDataType == TSDataType.OBJECT) {
        return false;
      }
      rowsByType.computeIfAbsent(sourceDataType, ignored -> new BitSet()).set(rowIndex);
    }

    // Convert each concrete type once, keeping nulls out of the conversion and restoring row order.
    final Type targetType = statementArrayType(targetDataType);
    final Object targetValues = targetType.createArray(rowCount);
    for (final Map.Entry<TSDataType, BitSet> entry : rowsByType.entrySet()) {
      final TSDataType sourceDataType = entry.getKey();
      final BitSet rows = entry.getValue();
      final Object values = statementArrayType(sourceDataType).createArray(rows.cardinality());
      final TypeServices.Pipe.VariantValueCopier copier =
          TypeServices.Pipe.VARIANT_VALUE_COPIER_SERVICE.call(Type.fromTsDataType(sourceDataType));
      int index = 0;
      for (int row = rows.nextSetBit(0); row >= 0; row = rows.nextSetBit(row + 1)) {
        copier.copy(sourceValues, row, values, index++);
      }
      final Object converted = ArrayConverter.convert(sourceDataType, targetDataType, values);
      index = 0;
      for (int row = rows.nextSetBit(0); row >= 0; row = rows.nextSetBit(row + 1)) {
        targetType.copyArrayElement(converted, index++, targetValues, row);
      }
    }

    columns[columnIndex] = targetValues;
    dataTypes[columnIndex] = targetDataType;
    return true;
  }

  private static boolean isSupportedVariantDataType(final TSDataType dataType) {
    return dataType != null
        && dataType != TSDataType.OBJECT
        && dataType != TSDataType.UNKNOWN
        && dataType != TSDataType.VECTOR
        && dataType != TSDataType.VARIANT;
  }

  private static Type statementArrayType(final TSDataType dataType) {
    // Statements and ArrayConverter use encoded int[] dates, while Tablet uses LocalDate[].
    return Type.fromTsDataType(dataType == TSDataType.DATE ? TSDataType.INT32 : dataType);
  }

  /**
   * Returns whether a tablet column has all state required for type conversion.
   *
   * <p>Partial insert processing can leave a measurement slot without a data type or value column
   * (and deserialized statements can contain arrays of different lengths). In that case the column
   * must be treated as failed instead of being indexed by the conversion path.
   */
  protected boolean isValidColumnForTypeConversion(
      final int columnIndex, final TSDataType dataType) {
    return dataType != null
        && dataTypes != null
        && columns != null
        && measurements != null
        && columnIndex >= 0
        && columnIndex < measurements.length
        && columnIndex < dataTypes.length
        && columnIndex < columns.length
        && measurements[columnIndex] != null
        && dataTypes[columnIndex] != null
        && columns[columnIndex] != null;
  }

  protected boolean originalCheckAndCastDataType(int columnIndex, TSDataType dataType) {
    return super.checkAndCastDataType(columnIndex, dataType);
  }

  @TableModel
  @Override
  public boolean isForceTypeConversion() {
    return true;
  }
}
