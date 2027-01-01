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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.metadata.PathNotExistException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.receiver.transform.converter.ValueConverter;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

public class PipeConvertedInsertRowStatement extends InsertRowStatement {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PipeConvertedInsertRowStatement.class);

  public PipeConvertedInsertRowStatement(final InsertRowStatement insertRowStatement) {
    super();
    // Statement
    isDebug = insertRowStatement.isDebug();
    // InsertBaseStatement
    devicePath = insertRowStatement.getDevicePath();
    isAligned = insertRowStatement.isAligned();
    measurementSchemas = insertRowStatement.getMeasurementSchemas();
    measurements = insertRowStatement.getMeasurements();
    dataTypes = insertRowStatement.getDataTypes();
    columnCategories = insertRowStatement.getColumnCategories();
    tagColumnIndices = insertRowStatement.getTagColumnIndices();
    attrColumnIndices = insertRowStatement.getAttrColumnIndices();
    writeToTable = insertRowStatement.isWriteToTable();
    databaseName = insertRowStatement.getDatabaseName().orElse(null);
    // InsertRowStatement
    time = insertRowStatement.getTime();
    values = insertRowStatement.getValues();
    isNeedInferType = insertRowStatement.isNeedInferType();
    deviceID = insertRowStatement.getRawTableDeviceID();

    // To ensure that the measurement remains unchanged during the WAL writing process, the array
    // needs to be copied before the failed Measurement mark can be deleted.
    final MeasurementSchema[] measurementSchemas = insertRowStatement.getMeasurementSchemas();
    if (measurementSchemas != null) {
      this.measurementSchemas = Arrays.copyOf(measurementSchemas, measurementSchemas.length);
    }

    final String[] measurements = insertRowStatement.getMeasurements();
    if (measurements != null) {
      this.measurements = Arrays.copyOf(measurements, measurements.length);
    }

    final TSDataType[] dataTypes = insertRowStatement.getDataTypes();
    if (dataTypes != null) {
      this.dataTypes = Arrays.copyOf(dataTypes, dataTypes.length);
    }

    final Map<Integer, FailedMeasurementInfo> failedMeasurementIndex2Info =
        insertRowStatement.getFailedMeasurementInfoMap();
    if (failedMeasurementIndex2Info != null) {
      this.failedMeasurementIndex2Info = new HashMap<>(failedMeasurementIndex2Info);
    }

    removeAllFailedMeasurementMarks();
  }

  @Override
  protected boolean checkAndCastDataType(int columnIndex, TSDataType dataType) {
    final TSDataType sourceDataType = dataTypes[columnIndex];
    if (sourceDataType == TSDataType.VARIANT || dataType == TSDataType.VARIANT) {
      return convertVariantValue(columnIndex, sourceDataType, dataType);
    }
    if (LOGGER.isInfoEnabled()) {
      PipeLogger.log(
          LOGGER::info,
          DataNodePipeMessages.PIPE_INSERTING_ROW_CASTING_TYPE_FROM,
          dataTypes[columnIndex],
          dataType);
    }
    values[columnIndex] =
        ValueConverter.convert(dataTypes[columnIndex], dataType, values[columnIndex]);
    dataTypes[columnIndex] = dataType;
    return true;
  }

  private boolean convertVariantValue(
      final int columnIndex, final TSDataType sourceDataType, final TSDataType targetDataType) {
    final Object sourceValue = values[columnIndex];
    if (sourceValue == null) {
      dataTypes[columnIndex] = targetDataType;
      return true;
    }

    if (sourceDataType == TSDataType.VARIANT) {
      if (!(sourceValue instanceof TsPrimitiveType)) {
        return false;
      }
      final TsPrimitiveType variantValue = (TsPrimitiveType) sourceValue;
      final TSDataType concreteDataType = variantValue.getDataType();
      if (!isSupportedVariantDataType(concreteDataType)) {
        return false;
      }
      if (targetDataType == TSDataType.VARIANT) {
        values[columnIndex] = variantValue;
      } else {
        if (!isSupportedVariantDataType(targetDataType)) {
          return false;
        }
        values[columnIndex] =
            ValueConverter.convert(concreteDataType, targetDataType, variantValue.getValue());
      }
      dataTypes[columnIndex] = targetDataType;
      return true;
    }

    if (targetDataType != TSDataType.VARIANT || !isSupportedVariantDataType(sourceDataType)) {
      return false;
    }
    values[columnIndex] = toVariantValue(sourceDataType, sourceValue);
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

  private static TsPrimitiveType toVariantValue(final TSDataType dataType, final Object value) {
    if (dataType == TSDataType.DATE) {
      final int encodedDate =
          value instanceof LocalDate
              ? DateUtils.parseDateExpressionToInt((LocalDate) value)
              : ((Number) value).intValue();
      return new TsPrimitiveType.TsInt(encodedDate, TSDataType.DATE);
    }

    final Type type = Type.fromTsDataType(dataType);
    final Object values = type.createArray(1);
    type.addValue(0, value, values);
    return type.getValueAsTsPrimitiveType(values, 0);
  }

  @Override
  public void transferType(ZoneId zoneId) throws QueryProcessException {
    if (measurementSchemas == null) {
      return;
    }
    for (int i = 0; i < measurementSchemas.length; i++) {
      if (!isColumnPresent(i) || dataTypes == null || i >= dataTypes.length) {
        continue;
      }
      // null when time series doesn't exist
      if (measurementSchemas[i] == null) {
        if (!IoTDBDescriptor.getInstance().getConfig().isEnablePartialInsert()) {
          throw new QueryProcessException(
              new PathNotExistException(
                  devicePath.getFullPath() + IoTDBConstant.PATH_SEPARATOR + measurements[i]));
        } else {
          markFailedMeasurement(
              i,
              new QueryProcessException(
                  new PathNotExistException(
                      devicePath.getFullPath() + IoTDBConstant.PATH_SEPARATOR + measurements[i])));
        }
        continue;
      }

      // parse string value to specific type
      dataTypes[i] = measurementSchemas[i].getType();
      if (values == null || i >= values.length || values[i] == null) {
        continue;
      }
      try {
        values[i] = ValueConverter.parse(values[i].toString(), dataTypes[i]);
      } catch (Exception e) {
        if (LOGGER.isWarnEnabled()) {
          PipeLogger.log(
              LOGGER::warn,
              DataNodePipeMessages.FAILED_TO_PARSE_ROW_VALUE_DURING_DATA_TYPE_CONVERSION,
              dataTypes[i]);
        }
        if (!IoTDBDescriptor.getInstance().getConfig().isEnablePartialInsert()) {
          throw e;
        } else {
          markFailedMeasurement(i, e);
        }
      }
    }

    isNeedInferType = false;
  }

  @TableModel
  @Override
  public boolean isForceTypeConversion() {
    return true;
  }
}
