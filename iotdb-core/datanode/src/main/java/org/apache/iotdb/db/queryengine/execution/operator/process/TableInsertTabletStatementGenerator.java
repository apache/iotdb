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

package org.apache.iotdb.db.queryengine.execution.operator.process;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.db.utils.TypeServices.SourceColumnToTabletValueWriter;
import org.apache.iotdb.db.utils.sorter.TableModelTabletEventSorter;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeFactory;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class TableInsertTabletStatementGenerator extends InsertTabletStatementGenerator {
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(TableInsertTabletStatementGenerator.class);

  private final String databaseName;
  private long writtenCount;
  private final int timeColumnIndex;
  private final TSDataType timeSourceDataType;
  private final TSDataType[] sourceDataTypes;
  private final TsTableColumnCategory[] columnCategories;
  private final SourceColumnToTabletValueWriter[] writers;

  public TableInsertTabletStatementGenerator(
      String databaseName,
      PartialPath targetTable,
      Map<String, InputLocation> measurementToInputLocationMap,
      Map<String, TSDataType> measurementToDataTypeMap,
      List<TSDataType> inputColumnTypes,
      List<TsTableColumnCategory> tsTableColumnCategories,
      boolean isAligned,
      int rowLimit,
      String timeColumnName,
      TSDataType timeSourceDataType) {
    super(
        targetTable,
        measurementToDataTypeMap.keySet().toArray(new String[0]),
        measurementToDataTypeMap.values().toArray(new TSDataType[0]),
        measurementToInputLocationMap.entrySet().stream()
            .filter(entry -> !entry.getKey().equalsIgnoreCase(timeColumnName))
            .map(Map.Entry::getValue)
            .toArray(InputLocation[]::new),
        measurementToDataTypeMap.values().stream().map(TypeFactory::getType).toArray(Type[]::new),
        isAligned,
        rowLimit);
    if (rowLimit <= 0) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeQueryMessages.EXCEPTION_ROWLIMIT_MUST_BE_POSITIVE_BUT_WAS_ARG_E10AF0CD,
              rowLimit));
    }
    this.databaseName = databaseName;
    this.writtenCount = 0L;
    this.sourceDataTypes = inputColumnTypes.toArray(new TSDataType[0]);
    this.columnCategories = tsTableColumnCategories.toArray(new TsTableColumnCategory[0]);
    this.timeColumnIndex = measurementToInputLocationMap.get(timeColumnName).getValueColumnIndex();
    this.timeSourceDataType = timeSourceDataType;
    this.writers = new SourceColumnToTabletValueWriter[dataTypes.length];
    for (int i = 0; i < dataTypes.length; i++) {
      if (!dataTypes[i].isBinary()) {
        this.writers[i] =
            TypeServices.StorageEngine.SOURCE_COLUMN_TO_TABLET_VALUE_WRITER_SERVICE.call(
                Type.fromTsDataType(dataTypes[i]));
      }
    }
    this.reset();
  }

  @Override
  public int processTsBlock(TsBlock tsBlock, int lastReadIndex) {
    int rowsToProcess = Math.min(tsBlock.getPositionCount() - lastReadIndex, rowLimit - rowCount);
    if (rowsToProcess <= 0) {
      return lastReadIndex;
    }

    Column[] valueColumns = tsBlock.getValueColumns();
    populateTimestamps(valueColumns[timeColumnIndex], lastReadIndex, rowsToProcess);

    for (int i = 0; i < measurements.length; i++) {
      Column valueColumn = valueColumns[inputLocations[i].getValueColumnIndex()];
      if (isAllNullColumn(valueColumn)) {
        // bitMaps[i] is marked NULL by default on reset().
        continue;
      }
      if (dataTypes[i].isBinary()) {
        processBinaryTargetColumn(
            valueColumn,
            sourceDataTypes[i],
            (Binary[]) columns[i],
            bitMaps[i],
            lastReadIndex,
            rowsToProcess);
      } else {
        processPrimitiveTargetColumn(
            valueColumn,
            writers[i],
            typeConvertors[i],
            columns[i],
            bitMaps[i],
            lastReadIndex,
            rowsToProcess);
      }
    }

    rowCount += rowsToProcess;
    writtenCount += rowsToProcess;
    return lastReadIndex + rowsToProcess;
  }

  private void populateTimestamps(Column timeColumn, int lastReadIndex, int rowsToProcess) {
    if (timeColumn instanceof NullColumn) {
      throw new SemanticException(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL);
    }
    boolean shouldCheckPrecision =
        (timeSourceDataType == TSDataType.INT32 || timeSourceDataType == TSDataType.INT64)
            && CommonDescriptor.getInstance().getConfig().isTimestampPrecisionCheckEnabled();
    if (timeColumn instanceof RunLengthEncodedColumn) {
      Column value = ((RunLengthEncodedColumn) timeColumn).getValue();
      if (value.isNull(0)) {
        throw new SemanticException(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL);
      }
      long timestamp = value.getLong(0);
      if (shouldCheckPrecision) {
        TimestampPrecisionUtils.checkTimestampPrecision(timestamp);
      }
      Arrays.fill(times, rowCount, rowCount + rowsToProcess, timestamp);
      return;
    }

    boolean mayHaveNull = timeColumn.mayHaveNull();
    for (int rowOffset = 0; rowOffset < rowsToProcess; rowOffset++) {
      int sourceRowIndex = lastReadIndex + rowOffset;
      if (mayHaveNull && timeColumn.isNull(sourceRowIndex)) {
        throw new SemanticException(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL);
      }
      long timestamp = timeColumn.getLong(sourceRowIndex);
      if (shouldCheckPrecision) {
        TimestampPrecisionUtils.checkTimestampPrecision(timestamp);
      }
      times[rowCount + rowOffset] = timestamp;
    }
  }

  private void processBinaryTargetColumn(
      Column valueColumn,
      TSDataType sourceType,
      Binary[] targetBinaries,
      BitMap bitMap,
      int lastReadIndex,
      int rowsToProcess) {
    // IntColumn.getBinary(int) formats raw integers without checking DATE; always format by
    // logical sourceType when DATE flows into a binary target.
    boolean isLogicalDate = (sourceType == TSDataType.DATE);

    if (valueColumn instanceof RunLengthEncodedColumn) {
      Column rleValue = ((RunLengthEncodedColumn) valueColumn).getValue();
      Binary value = isLogicalDate ? formatDateToBinary(rleValue.getInt(0)) : rleValue.getBinary(0);
      Arrays.fill(targetBinaries, rowCount, rowCount + rowsToProcess, value);
      bitMap.unmarkRange(rowCount, rowsToProcess);
      return;
    }

    boolean mayHaveNull = valueColumn.mayHaveNull();
    for (int rowOffset = 0; rowOffset < rowsToProcess; rowOffset++) {
      int sourceRowIndex = lastReadIndex + rowOffset;
      if (mayHaveNull && valueColumn.isNull(sourceRowIndex)) {
        continue;
      }
      int targetRowIndex = rowCount + rowOffset;
      targetBinaries[targetRowIndex] =
          isLogicalDate
              ? formatDateToBinary(valueColumn.getInt(sourceRowIndex))
              : valueColumn.getBinary(sourceRowIndex);
      if (mayHaveNull) {
        bitMap.unmark(targetRowIndex);
      }
    }
    if (!mayHaveNull) {
      bitMap.unmarkRange(rowCount, rowsToProcess);
    }
  }

  private void processPrimitiveTargetColumn(
      Column valueColumn,
      SourceColumnToTabletValueWriter writer,
      Type typeConvertor,
      Object targetColumn,
      BitMap bitMap,
      int lastReadIndex,
      int rowsToProcess) {
    boolean mayHaveNull = valueColumn.mayHaveNull();
    for (int rowOffset = 0; rowOffset < rowsToProcess; rowOffset++) {
      int sourceRowIndex = lastReadIndex + rowOffset;
      if (mayHaveNull && valueColumn.isNull(sourceRowIndex)) {
        continue;
      }
      int targetRowIndex = rowCount + rowOffset;
      writer.write(typeConvertor, valueColumn, sourceRowIndex, targetColumn, targetRowIndex);
      if (mayHaveNull) {
        bitMap.unmark(targetRowIndex);
      }
    }
    if (!mayHaveNull) {
      bitMap.unmarkRange(rowCount, rowsToProcess);
    }
  }

  private static Binary formatDateToBinary(int date) {
    if (date >= 0 && date <= 99_999_999) {
      int year = date / 10000;
      int monthDay = date % 10000;
      int month = monthDay / 100;
      int day = monthDay % 100;
      byte[] bytes = new byte[10];
      bytes[0] = (byte) ('0' + (year / 1000));
      bytes[1] = (byte) ('0' + ((year / 100) % 10));
      bytes[2] = (byte) ('0' + ((year / 10) % 10));
      bytes[3] = (byte) ('0' + (year % 10));
      bytes[4] = '-';
      bytes[5] = (byte) ('0' + (month / 10));
      bytes[6] = (byte) ('0' + (month % 10));
      bytes[7] = '-';
      bytes[8] = (byte) ('0' + (day / 10));
      bytes[9] = (byte) ('0' + (day % 10));
      return new Binary(bytes);
    }
    return new Binary(TSDataType.getDateStringValue(date), StandardCharsets.UTF_8);
  }

  private static boolean isAllNullColumn(Column column) {
    // All-null builders may expose a typed INT32 null block even for a different logical type.
    return column instanceof NullColumn
        || (column instanceof RunLengthEncodedColumn
            && ((RunLengthEncodedColumn) column).getValue().isNull(0));
  }

  @Override
  public InsertTabletStatement constructInsertTabletStatement() {
    InsertTabletStatement insertTabletStatement = super.constructInsertTabletStatement();
    // Isolate per-statement metadata arrays from downstream in-place TAG reordering (swapColumn).
    insertTabletStatement.setMeasurements(measurements.clone());
    insertTabletStatement.setDataTypes(dataTypes.clone());
    insertTabletStatement.setTypeConvertors(typeConvertors.clone());
    insertTabletStatement.setInputLocations(inputLocations.clone());
    insertTabletStatement.setDatabaseName(databaseName);
    insertTabletStatement.setWriteToTable(true);
    // The rows of the SELECT output are not ordered: a join, an ORDER BY DESC or a scan over
    // several devices can emit them in any order, while the storage layer documents that it
    // assumes the rows of a device are ascending in time. Restore that order here, before the
    // statement leaves the INSERT INTO path.
    final TableModelTabletEventSorter sorter =
        new TableModelTabletEventSorter(insertTabletStatement);
    sorter.sortByTimestampIfNecessary();
    insertTabletStatement.setOriginalRowIndexes(sorter.getRowPermutation());
    return insertTabletStatement;
  }

  @Override
  public long getWrittenCount() {
    return writtenCount;
  }

  @Override
  public long getWrittenCount(String measurement) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages.GETWRITTENCOUNT_MEASUREMENT_IS_NOT_SUPPORTED);
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + ramBytesUsedByTimeAndColumns()
        + RamUsageEstimator.sizeOf(measurements)
        + sizeOf(dataTypes, TSDataType.class)
        + sizeOf(inputLocations, InputLocation.class)
        + sizeOf(typeConvertors, Type.class)
        + sizeOf(sourceDataTypes, TSDataType.class)
        + sizeOf(columnCategories, TsTableColumnCategory.class)
        + RamUsageEstimator.shallowSizeOf(writers);
  }
}
