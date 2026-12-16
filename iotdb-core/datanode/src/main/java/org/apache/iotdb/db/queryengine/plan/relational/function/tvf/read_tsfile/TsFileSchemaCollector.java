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

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.apache.iotdb.commons.schema.table.TsTable.TIME_COLUMN_NAME;

final class TsFileSchemaCollector extends AbstractTsFileSchemaCollector<TableSchema> {
  private final String specifiedTableName;
  private String tableName;
  private MergedTableSchemaBuilder schemaBuilder;
  private TableSchema mergedTableSchema;

  TsFileSchemaCollector(String specifiedTableName, MPPQueryContext mppQueryContext) {
    super(mppQueryContext);
    this.specifiedTableName =
        specifiedTableName == null ? null : specifiedTableName.toLowerCase(Locale.ENGLISH);
    this.tableName = this.specifiedTableName;
  }

  String getTableName() {
    return tableName;
  }

  TableSchema getMergedTableSchema() {
    return mergedTableSchema;
  }

  @Override
  void merge(TableSchema tableSchema) {
    String currentTableName = tableSchema.getTableName().toLowerCase(Locale.ENGLISH);
    if (tableName == null) {
      tableName = currentTableName;
    } else if (!tableName.equals(currentTableName)) {
      throw new UDFArgumentNotValidException(
          String.format(
              DataNodeQueryMessages.CANNOT_INFER_TABLE_NAME_FROM_TSFILES_MULTIPLE_TABLES,
              tableName,
              currentTableName));
    }
    if (schemaBuilder == null) {
      schemaBuilder = new MergedTableSchemaBuilder(tableName, tableSchema);
    } else {
      schemaBuilder.merge(tableSchema);
    }
    mergedTableSchema = schemaBuilder.build();
  }

  @Override
  TableSchema readSchema(File tsFile, TsFileSequenceReader reader) {
    try {
      return selectTableSchema(specifiedTableName, tsFile, reader.getTableSchemaMap());
    } catch (UDFArgumentNotValidException e) {
      throw e;
    } catch (Exception e) {
      throw failedToReadTableSchemaException(tsFile);
    }
  }

  private TableSchema selectTableSchema(
      String specifiedTableName, File tsFile, Map<String, TableSchema> tableSchemaMap) {
    try {
      if (specifiedTableName != null) {
        return tableSchemaMap.get(specifiedTableName.toLowerCase(Locale.ENGLISH));
      }
      if (tableSchemaMap.isEmpty()) {
        throw new UDFArgumentNotValidException(
            DataNodeQueryMessages.CANNOT_INFER_TABLE_NAME_FROM_TSFILE_NO_TABLE_SCHEMA
                + tsFile.getAbsolutePath());
      }
      if (tableSchemaMap.size() > 1) {
        throw new UDFArgumentNotValidException(
            DataNodeQueryMessages.CANNOT_INFER_TABLE_NAME_FROM_TSFILE_MULTIPLE_TABLES
                + tsFile.getAbsolutePath());
      }
      return tableSchemaMap.values().iterator().next();
    } catch (UDFArgumentNotValidException e) {
      throw e;
    } catch (Exception e) {
      throw failedToReadTableSchemaException(tsFile);
    }
  }

  private UDFArgumentNotValidException failedToReadTableSchemaException(File tsFile) {
    return new UDFArgumentNotValidException(
        DataNodeQueryMessages.FAILED_TO_READ_TABLE_SCHEMA_FROM_TSFILE + tsFile.getAbsolutePath());
  }

  private static class MergedTableSchemaBuilder {
    private final String tableName;
    private IMeasurementSchema timeColumnSchema;
    private final List<IMeasurementSchema> tagColumnSchemas = new ArrayList<>();
    private final Map<String, IMeasurementSchema> fieldColumnSchemaMap = new LinkedHashMap<>();
    private final Map<String, ColumnCategory> columnCategoryMap = new LinkedHashMap<>();

    private MergedTableSchemaBuilder(String tableName, TableSchema tableSchema) {
      this.tableName = tableName.toLowerCase(Locale.ENGLISH);
      merge(tableSchema);
    }

    private void merge(TableSchema tableSchema) {
      IMeasurementSchema currentTimeColumn = null;
      List<IMeasurementSchema> currentTagColumns = new ArrayList<>();
      List<IMeasurementSchema> currentFieldColumns = new ArrayList<>();
      List<IMeasurementSchema> columnSchemas = tableSchema.getColumnSchemas();
      List<ColumnCategory> columnCategories = tableSchema.getColumnTypes();

      for (int i = 0; i < columnCategories.size(); i++) {
        ColumnCategory currentCategory = columnCategories.get(i);
        if (currentCategory == ColumnCategory.TIME) {
          if (currentTimeColumn != null) {
            throw new UDFArgumentNotValidException(
                DataNodeQueryMessages.MULTIPLE_TIME_COLUMNS_FOUND_WHEN_MERGING_TABLE_SCHEMA
                    + tableName);
          }
          currentTimeColumn = columnSchemas.get(i);
        } else if (currentCategory == ColumnCategory.TAG) {
          checkAndRecordColumnCategory(columnSchemas.get(i), currentCategory);
          currentTagColumns.add(columnSchemas.get(i));
        } else if (currentCategory == ColumnCategory.FIELD) {
          checkAndRecordColumnCategory(columnSchemas.get(i), currentCategory);
          currentFieldColumns.add(columnSchemas.get(i));
        }
      }

      mergeTimeColumn(currentTimeColumn);
      mergeTagColumns(currentTagColumns);
      mergeFieldColumns(currentFieldColumns);
    }

    private void mergeTimeColumn(IMeasurementSchema currentTimeColumn) {
      if (currentTimeColumn == null) {
        return;
      }
      if (timeColumnSchema == null) {
        timeColumnSchema = currentTimeColumn;
        return;
      }
      if (!timeColumnSchema.getMeasurementName().equals(currentTimeColumn.getMeasurementName())
          || currentTimeColumn.getType() != TSDataType.TIMESTAMP) {
        throw new UDFArgumentNotValidException(
            DataNodeQueryMessages.TIME_COLUMN_CONFLICTS_WHEN_MERGING_TABLE_SCHEMA + tableName);
      }
    }

    private void mergeTagColumns(List<IMeasurementSchema> currentTagColumns) {
      int prefixLength = Math.min(tagColumnSchemas.size(), currentTagColumns.size());
      for (int i = 0; i < prefixLength; i++) {
        if (!tagColumnSchemas
            .get(i)
            .getMeasurementName()
            .equals(currentTagColumns.get(i).getMeasurementName())) {
          throw new UDFArgumentNotValidException(
              DataNodeQueryMessages.TAG_COLUMNS_CONFLICT_WHEN_MERGING_TABLE_SCHEMA + tableName);
        }
      }
      tagColumnSchemas.addAll(currentTagColumns.subList(prefixLength, currentTagColumns.size()));
    }

    private void mergeFieldColumns(List<IMeasurementSchema> currentFieldColumns) {
      for (IMeasurementSchema fieldColumn : currentFieldColumns) {
        String fieldName = fieldColumn.getMeasurementName().toLowerCase(Locale.ENGLISH);
        IMeasurementSchema existingColumn = fieldColumnSchemaMap.get(fieldName);
        if (existingColumn != null
            && !existingColumn.getType().isCompatible(fieldColumn.getType())) {
          throw new UDFArgumentNotValidException(
              String.format(
                  DataNodeQueryMessages
                      .FIELD_COLUMN_HAS_CONFLICTING_DATA_TYPES_WHEN_MERGING_TABLE_SCHEMA,
                  fieldColumn.getMeasurementName(),
                  tableName));
        }
        fieldColumnSchemaMap.putIfAbsent(fieldName, fieldColumn);
      }
    }

    private void checkAndRecordColumnCategory(
        IMeasurementSchema columnSchema, ColumnCategory currentCategory) {
      String columnName = columnSchema.getMeasurementName().toLowerCase(Locale.ENGLISH);
      ColumnCategory existingCategory = columnCategoryMap.get(columnName);
      if (existingCategory != null && existingCategory != currentCategory) {
        throw new UDFArgumentNotValidException(
            String.format(
                DataNodeQueryMessages.COLUMN_HAS_CONFLICTING_CATEGORIES_WHEN_MERGING_TABLE_SCHEMA,
                columnSchema.getMeasurementName(),
                tableName));
      }
      columnCategoryMap.putIfAbsent(columnName, currentCategory);
    }

    private TableSchema build() {
      List<IMeasurementSchema> columnSchemas = new ArrayList<>();
      List<ColumnCategory> columnCategories = new ArrayList<>();
      columnSchemas.add(
          timeColumnSchema == null
              ? new MeasurementSchema(TIME_COLUMN_NAME, TSDataType.TIMESTAMP)
              : timeColumnSchema);
      columnCategories.add(ColumnCategory.TIME);
      for (IMeasurementSchema tagColumnSchema : tagColumnSchemas) {
        columnSchemas.add(tagColumnSchema);
        columnCategories.add(ColumnCategory.TAG);
      }
      for (IMeasurementSchema fieldColumnSchema : fieldColumnSchemaMap.values()) {
        columnSchemas.add(fieldColumnSchema);
        columnCategories.add(ColumnCategory.FIELD);
      }
      return new TableSchema(tableName, columnSchemas, columnCategories);
    }
  }
}
