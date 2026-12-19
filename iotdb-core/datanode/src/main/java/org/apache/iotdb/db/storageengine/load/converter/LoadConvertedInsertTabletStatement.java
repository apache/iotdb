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

package org.apache.iotdb.db.storageengine.load.converter;

import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.receiver.transform.converter.ArrayConverter;
import org.apache.iotdb.db.pipe.receiver.transform.statement.PipeConvertedInsertTabletStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LoadConvertedInsertTabletStatement extends PipeConvertedInsertTabletStatement {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(LoadConvertedInsertTabletStatement.class);

  private final boolean shouldConvertOnTypeMismatch;

  public LoadConvertedInsertTabletStatement(
      final InsertTabletStatement insertTabletStatement,
      final boolean shouldConvertOnTypeMismatch) {
    super(insertTabletStatement);
    this.shouldConvertOnTypeMismatch = shouldConvertOnTypeMismatch;
  }

  @Override
  protected boolean checkAndCastDataType(int columnIndex, TSDataType dataType) {
    if (!shouldConvertOnTypeMismatch) {
      return originalCheckAndCastDataType(columnIndex, dataType);
    }

    if (!isValidColumnForTypeConversion(columnIndex, dataType)) {
      return false;
    }

    if (dataTypes[columnIndex] == TSDataType.VARIANT || dataType == TSDataType.VARIANT) {
      return super.checkAndCastDataType(columnIndex, dataType);
    }

    if (dataType.isCompatible(dataTypes[columnIndex])) {
      return originalCheckAndCastDataType(columnIndex, dataType);
    }

    LOGGER.info(
        StorageEngineMessages.STORAGE_LOG_LOAD_INSERTING_TABLET_TO_CASTING_TYPE_FROM_TO_AE808A8B,
        devicePath,
        measurements[columnIndex],
        dataTypes[columnIndex],
        dataType);
    columns[columnIndex] =
        ArrayConverter.convert(dataTypes[columnIndex], dataType, columns[columnIndex]);
    dataTypes[columnIndex] = dataType;
    return true;
  }

  @TableModel
  @Override
  public boolean isForceTypeConversion() {
    return shouldConvertOnTypeMismatch;
  }
}
