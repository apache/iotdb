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

package org.apache.iotdb.db.queryengine.plan.analyze.load;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.TableSchema;
import org.apache.iotdb.commons.schema.table.TsFileTableSchemaUtil;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.load.LoadAnalyzeException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeInvalidPathException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeMissingDatabaseException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeTypeMismatchException;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.ClusterConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ITimeIndex;
import org.apache.iotdb.db.storageengine.load.memory.LoadTsFileMemoryBlock;
import org.apache.iotdb.db.storageengine.load.memory.LoadTsFileMemoryManager;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.type.TypeEnum;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.commons.schema.MemUsageUtil.computeStringMemUsage;
import static org.apache.iotdb.db.queryengine.plan.execution.config.TableConfigTaskVisitor.validateDatabaseName;

public class LoadTsFileTableSchemaCache {
  private static final Logger LOGGER = LoggerFactory.getLogger(LoadTsFileTableSchemaCache.class);

  private static final int BATCH_FLUSH_TABLE_DEVICE_NUMBER;
  private static final long ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES;

  static {
    final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();
    BATCH_FLUSH_TABLE_DEVICE_NUMBER =
        CONFIG.getLoadTsFileAnalyzeSchemaBatchFlushTableDeviceNumber();
    ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES =
        CONFIG.getLoadTsFileAnalyzeSchemaMemorySizeInBytes() <= 0
            ? ((long) BATCH_FLUSH_TABLE_DEVICE_NUMBER) << 10
            : CONFIG.getLoadTsFileAnalyzeSchemaMemorySizeInBytes();
  }

  private final LoadTsFileMemoryBlock block;

  private String database;
  private String currentTsFilePath;
  private boolean needToCreateDatabase;
  private Map<String, org.apache.tsfile.file.metadata.TableSchema> tableSchemaMap;

  /** Tables whose schema has already been created and verified for the file being analyzed. */
  private final Set<String> verifiedTables = new HashSet<>();

  // table name -> VARIANT field name -> zero-based index shared by every device's type array.
  private final Map<String, Map<String, Integer>> tableVariantColumnIndices = new HashMap<>();

  private final Metadata metadata;
  private final MPPQueryContext context;
  private final boolean shouldVerifyDataType;
  private final boolean allowAutoCreateSchema;

  private Map<String, Set<IDeviceID>> currentBatchTable2Devices;
  private final Map<IDeviceID, TSDataType[]> currentBatchDeviceColumnTypes = new HashMap<>();

  // tableName -> Pair<device column count, device column mapping>
  private Map<String, Pair<Integer, Map<Integer, Integer>>> tableTagColumnMapper = new HashMap<>();

  private PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> currentModifications;
  private ITimeIndex currentTimeIndex;

  private long batchTable2DevicesMemoryUsageSizeInBytes = 0;
  private long tableTagColumnMapperMemoryUsageSizeInBytes = 0;
  private long currentModificationsMemoryUsageSizeInBytes = 0;
  private long currentTimeIndexMemoryUsageSizeInBytes = 0;

  private int currentBatchDevicesCount = 0;
  private final AtomicBoolean needDecode4DifferentTimeColumn = new AtomicBoolean(false);

  public LoadTsFileTableSchemaCache(
      final Metadata metadata,
      final MPPQueryContext context,
      final boolean needToCreateDatabase,
      final boolean shouldVerifyDataType)
      throws LoadRuntimeOutOfMemoryException {
    this(metadata, context, needToCreateDatabase, shouldVerifyDataType, true);
  }

  public LoadTsFileTableSchemaCache(
      final Metadata metadata,
      final MPPQueryContext context,
      final boolean needToCreateDatabase,
      final boolean shouldVerifyDataType,
      final boolean allowAutoCreateSchema)
      throws LoadRuntimeOutOfMemoryException {
    this.block =
        LoadTsFileMemoryManager.getInstance()
            .allocateMemoryBlock(ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES);
    this.metadata = metadata;
    this.context = context;
    this.shouldVerifyDataType = shouldVerifyDataType;
    this.allowAutoCreateSchema =
        allowAutoCreateSchema
            && IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled()
            && (context == null
                || context.getSession() == null
                || context.getSession().isEnableAutoCreateSchema());
    this.currentBatchTable2Devices = new HashMap<>();
    this.currentModifications = PatternTreeMapFactory.getModsPatternTreeMap();
    this.needToCreateDatabase = needToCreateDatabase;
  }

  public void setDatabase(final String database) {
    this.database = database;
  }

  public void setCurrentTsFilePath(final String currentTsFilePath) {
    this.currentTsFilePath = currentTsFilePath;
  }

  public void setTableSchemaMap(
      final Map<String, org.apache.tsfile.file.metadata.TableSchema> tableSchemaMap) {
    this.tableSchemaMap = tableSchemaMap;
    this.verifiedTables.clear();
    this.tableVariantColumnIndices.clear();
  }

  public void validateTableSchemaMap() throws LoadAnalyzeException {
    if (Objects.isNull(tableSchemaMap)) {
      return;
    }

    for (final Map.Entry<String, org.apache.tsfile.file.metadata.TableSchema> entry :
        tableSchemaMap.entrySet()) {
      validateTableName(entry.getKey());
      if (Objects.nonNull(entry.getValue())) {
        validateTableName(entry.getValue().getTableName());
      }
    }
  }

  public void autoCreateAndVerify(
      final IDeviceID device, final List<TimeseriesMetadata> measurements)
      throws LoadAnalyzeException {
    validateTableName(device.getTableName());
    if (isDeviceDeletedByMods(device)) {
      return;
    }

    // A device may span metadata batches. Wait for the next device to flush the complete row.
    if (shouldFlushDevices() && !currentBatchDeviceColumnTypes.containsKey(device)) {
      flush();
    }
    try {
      createTableAndDatabaseIfNecessary(device.getTableName());
    } catch (final Exception e) {
      if (IoTDBDescriptor.getInstance().getConfig().isSkipFailedTableSchemaCheck()) {
        LOGGER.info(
            DataNodeQueryMessages
                .FAILED_TO_CHECK_TABLE_SCHEMA_WILL_SKIP_BECAUSE_SKIPFAILEDTABLESCHEMACHECK_IS_SET_TO_TRUE,
            e.getMessage());
      } else {
        throw e;
      }
    }

    addDevice(device, measurements);
    if (!tableVariantColumnIndices.containsKey(device.getTableName()) && shouldFlushDevices()) {
      flush();
    }
  }

  public boolean isDeviceDeletedByMods(final IDeviceID device) {
    try {
      return ModificationUtils.isDeviceDeletedByMods(
          currentModifications, currentTimeIndex, device, true);
    } catch (final IllegalPathException e) {
      LOGGER.warn(
          DataNodeQueryMessages
              .FAILED_TO_CHECK_IF_DEVICE_ARG_IS_DELETED_BY_MODS_WILL_SEE_IT_AS_NOT_DELETED,
          device,
          e);
      return false;
    }
  }

  private void addDevice(final IDeviceID device, final List<TimeseriesMetadata> measurements) {
    final String tableName = device.getTableName();
    long memoryUsageSizeInBytes = 0;
    if (!currentBatchTable2Devices.containsKey(tableName)) {
      memoryUsageSizeInBytes += computeStringMemUsage(tableName);
    }
    if (currentBatchTable2Devices.computeIfAbsent(tableName, k -> new HashSet<>()).add(device)) {
      memoryUsageSizeInBytes += device.ramBytesUsed();
      currentBatchDevicesCount++;
    }

    final Map<String, Integer> indices = tableVariantColumnIndices.get(tableName);
    if (indices != null) {
      TSDataType[] types = currentBatchDeviceColumnTypes.get(device);
      if (types == null) {
        types = new TSDataType[indices.size()];
        currentBatchDeviceColumnTypes.put(device, types);
        // Account for both the source row and its mutable copy during validation.
        memoryUsageSizeInBytes += 2L * RamUsageEstimator.shallowSizeOf(types);
      }
      for (final TimeseriesMetadata measurement : measurements) {
        final Integer index = indices.get(measurement.getMeasurementId());
        if (index == null || measurement.getStatistics().getCount() == 0) {
          continue;
        }
        // The table declares VARIANT, but the device's series stores the physical chunk type.
        final TSDataType type = measurement.getTsDataType();
        if (isSupportedVariantDataType(type)) {
          types[index] = type;
        }
      }
    }

    if (memoryUsageSizeInBytes > 0) {
      batchTable2DevicesMemoryUsageSizeInBytes += memoryUsageSizeInBytes;
      block.addMemoryUsage(memoryUsageSizeInBytes);
    }
  }

  private boolean shouldFlushDevices() {
    return !block.hasEnoughMemory() || currentBatchDevicesCount >= BATCH_FLUSH_TABLE_DEVICE_NUMBER;
  }

  public void flush() throws LoadAnalyzeException {
    doAutoCreateAndVerify();
    clearDevices();
  }

  private void doAutoCreateAndVerify() throws SemanticException, LoadAnalyzeException {
    if (currentBatchTable2Devices.isEmpty()) {
      return;
    }

    try {
      for (final Map.Entry<String, Set<IDeviceID>> entry : currentBatchTable2Devices.entrySet()) {
        final String tableName = entry.getKey();
        final List<IDeviceID> devices = new ArrayList<>(entry.getValue());
        final ITableDeviceSchemaValidation request =
            createTableSchemaValidation(tableName, devices);
        metadata.validateDeviceSchema(request, context);
        validateVariantColumnTypes(devices, request);
      }
    } catch (LoadAnalyzeTypeMismatchException e) {
      throw e;
    } catch (Exception e) {
      // Preserve region unavailability so Active LOAD can retry while schema regions recover.
      Throwable current = e;
      while (current != null) {
        if (current instanceof IoTDBRuntimeException
            && ((IoTDBRuntimeException) current).getErrorCode()
                == TSStatusCode.NO_AVAILABLE_REGION_GROUP.getStatusCode()) {
          throw (IoTDBRuntimeException) current;
        }
        if (current instanceof IoTDBException
            && ((IoTDBException) current).getErrorCode()
                == TSStatusCode.NO_AVAILABLE_REGION_GROUP.getStatusCode()) {
          throw new IoTDBRuntimeException(
              current.getMessage(),
              current,
              TSStatusCode.NO_AVAILABLE_REGION_GROUP.getStatusCode());
        }
        current = current.getCause();
      }
      LOGGER.warn(DataNodeQueryMessages.AUTO_CREATE_OR_VERIFY_SCHEMA_ERROR, e);
      throw new SemanticException(
          String.format(
              DataNodeQueryMessages.AUTO_CREATE_OR_VERIFY_SCHEMA_ERROR_DETAIL_S, e.getMessage()));
    }
  }

  private void validateVariantColumnTypes(
      final List<IDeviceID> devices, final ITableDeviceSchemaValidation request)
      throws LoadAnalyzeTypeMismatchException {
    final List<String> columns = request.getVariantColumnNameList();
    final List<TSDataType[]> confirmedTypes = request.getVariantColumnTypeList();
    for (int row = 0; row < confirmedTypes.size(); row++) {
      final IDeviceID device = devices.get(row);
      final TSDataType[] sourceTypes = currentBatchDeviceColumnTypes.get(device);
      final TSDataType[] targetTypes = confirmedTypes.get(row);
      for (int i = 0; i < columns.size(); i++) {
        final TSDataType sourceType = sourceTypes[i];
        final TSDataType targetType = targetTypes[i];
        if (sourceType == null) {
          continue;
        }
        if (!isSupportedVariantDataType(targetType)) {
          throw new LoadAnalyzeTypeMismatchException(
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_VARIANT_TYPE_BINDING_WAS_NOT_RESOLVED_AFTER_SCHEMA_VALIDATION_FOR_DEVICE_ARG_IN_TABLE_ARG_COLUMN_ARG_BE6E437C,
                  device,
                  request.getTableName(),
                  columns.get(i)));
        }
        if (targetType.isCompatible(sourceType)) {
          continue;
        }
        final String message =
            String.format(
                DataNodeQueryMessages
                    .MESSAGE_VARIANT_DATA_TYPE_MISMATCH_FOR_DEVICE_ARG_IN_TABLE_ARG_COLUMN_ARG_SOURCE_TYPE_ARG_TARGET_TYPE_ARG_FA2F8E06,
                device,
                request.getTableName(),
                columns.get(i),
                sourceType,
                targetType);
        if (shouldVerifyDataType) {
          throw new LoadAnalyzeTypeMismatchException(message);
        }
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(message);
        }
      }
    }
  }

  private static boolean isSupportedVariantDataType(final TSDataType dataType) {
    return dataType != null
        && dataType != TSDataType.OBJECT
        && dataType != TSDataType.UNKNOWN
        && dataType != TSDataType.VECTOR
        && dataType != TSDataType.VARIANT;
  }

  private ITableDeviceSchemaValidation createTableSchemaValidation(
      final String tableName, final List<IDeviceID> sourceDevices) {
    final Map<String, Integer> indices = tableVariantColumnIndices.get(tableName);
    final List<String> columns =
        indices == null ? Collections.emptyList() : List.copyOf(indices.keySet());
    final List<TSDataType[]> types;
    if (columns.isEmpty()) {
      types = Collections.emptyList();
    } else {
      // validateDeviceSchema fills existing bindings in place. Keep the file types for comparison.
      types = new ArrayList<>(sourceDevices.size());
      for (final IDeviceID device : sourceDevices) {
        types.add(currentBatchDeviceColumnTypes.get(device).clone());
      }
    }
    return new ITableDeviceSchemaValidation() {

      @Override
      public String getDatabase() {
        return database;
      }

      @Override
      public String getTableName() {
        return tableName;
      }

      @Override
      public List<Object[]> getDeviceIdList() {
        final List<Object[]> devices = new ArrayList<>();
        final Pair<Integer, Map<Integer, Integer>> tagColumnCountAndMapper =
            tableTagColumnMapper.get(tableName);
        if (Objects.isNull(tagColumnCountAndMapper)) {
          // This should not happen
          LOGGER.warn(DataNodeQueryMessages.FAILED_TO_FIND_TAG_COLUMN_MAPPING_FOR_TABLE, tableName);
        }

        for (final IDeviceID device : sourceDevices) {
          if (Objects.isNull(tagColumnCountAndMapper)) {
            devices.add(Arrays.copyOfRange(device.getSegments(), 1, device.getSegments().length));
            continue;
          }

          final Object[] deviceIdArray = new String[tagColumnCountAndMapper.getLeft()];
          for (final Map.Entry<Integer, Integer> fileColumn2RealColumn :
              tagColumnCountAndMapper.getRight().entrySet()) {
            final int fileColumnIndex = fileColumn2RealColumn.getKey();
            final int realColumnIndex = fileColumn2RealColumn.getValue();
            deviceIdArray[realColumnIndex] =
                fileColumnIndex + 1 < device.getSegments().length
                    ? device.getSegments()[fileColumnIndex + 1]
                    : null;
          }
          devices.add(truncateNullSuffixesOfDeviceIdSegments(deviceIdArray));
        }
        return devices;
      }

      @Override
      public List<String> getAttributeColumnNameList() {
        return Collections.emptyList();
      }

      @Override
      public List<Object[]> getAttributeValueList() {
        return Collections.nCopies(sourceDevices.size(), new Object[0]);
      }

      @Override
      public List<String> getVariantColumnNameList() {
        return columns;
      }

      @Override
      public List<TSDataType[]> getVariantColumnTypeList() {
        return types;
      }

      @Override
      public void setVariantColumnType(
          final int deviceIndex, final int variantColumnIndex, final TSDataType boundType) {
        types.get(deviceIndex)[variantColumnIndex] = boundType;
      }
    };
  }

  private static Object[] truncateNullSuffixesOfDeviceIdSegments(Object[] segments) {
    int lastNonNullIndex = segments.length - 1;
    while (lastNonNullIndex >= 1 && segments[lastNonNullIndex] == null) {
      lastNonNullIndex--;
    }
    return Arrays.copyOf(segments, lastNonNullIndex + 1);
  }

  public void createTableAndDatabaseIfNecessary(final String tableName)
      throws LoadAnalyzeException {
    validateTableName(tableName);
    final Map<String, org.apache.tsfile.file.metadata.TableSchema> fileTableSchemaMap =
        this.tableSchemaMap;
    org.apache.tsfile.file.metadata.TableSchema schema =
        Objects.isNull(fileTableSchemaMap) ? null : fileTableSchemaMap.remove(tableName);
    if (!verifiedTables.add(tableName)) {
      // Another device of this table has already triggered the creation and verification.
      return;
    }
    if (Objects.isNull(schema)) {
      // The TsFile has no schema entry for this table. Complete it from the table in IoTDB so that
      // the table is still created and verified and the tag column mapping stays correct, instead
      // of silently skipping the whole check.
      schema = resolveTableSchemaFromCache(tableName);
      if (Objects.isNull(schema)) {
        throw new LoadAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_THE_SCHEMA_OF_TABLE_ARG_IS_MISSING_IN_THE_TSFILE_AND_THE_TABLE_DOES_NOT_EXIST_IN_DATABASE_ARG_SO_THE_FILE_CANNOT_BE_LOADED_D910A1AA,
                tableName,
                database));
      }
      LOGGER.warn(
          DataNodeQueryMessages
              .LOG_TABLE_ARG_HAS_NO_SCHEMA_ENTRY_IN_THE_TSFILE_WILL_USE_THE_SCHEMA_OF_THE_TABLE_IN_IOTDB_F7ED883F,
          tableName);
    } else if (isTimeOnlyTableSchema(schema)) {
      // The schema entry keeps no column other than time (e.g. it was completed after the table
      // had been dropped or a pipe-built file carries only the table name). Such a schema cannot
      // pass the header validation, complete it from the table in IoTDB when the table exists.
      final org.apache.tsfile.file.metadata.TableSchema cachedSchema =
          resolveTableSchemaFromCache(tableName);
      if (Objects.nonNull(cachedSchema)) {
        schema = cachedSchema;
        LOGGER.warn(
            DataNodeQueryMessages
                .LOG_TABLE_ARG_HAS_NO_COLUMN_OTHER_THAN_TIME_IN_ITS_SCHEMA_ENTRY_IN_THE_TSFILE_WILL_USE_THE_SCHEMA_OF_THE_TABLE_IN_IOTDB_EB6C0BE1,
            tableName);
      }
    }

    // Check on creation, do not auto-create tables or database that cannot be inserted
    AuthorityChecker.getAccessControl()
        .checkCanInsertIntoTable(
            context.getSession().getUserName(),
            new QualifiedObjectName(database, tableName),
            context);

    if (needToCreateDatabase) {
      autoCreateTableDatabaseIfAbsent(database);
      needToCreateDatabase = false;
    }
    final TableSchema fileSchema = TableSchema.fromTsFileTableSchema(tableName, schema);
    final TableSchema realSchema =
        metadata
            .validateTableHeaderSchema4TsFile(
                database,
                fileSchema,
                context,
                allowAutoCreateSchema,
                true,
                needDecode4DifferentTimeColumn)
            .orElse(null);
    if (Objects.isNull(realSchema)) {
      throw new LoadAnalyzeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_FAILED_TO_VALIDATE_SCHEMA_FOR_TABLE_S_S_D7031B7B,
              fileSchema.getTableName(),
              fileSchema));
    }
    verifyTableDataTypeAndGenerateTagColumnMapper(fileSchema, realSchema);
  }

  private void validateTableName(final String tableName) throws LoadAnalyzeException {
    if (Objects.isNull(tableName) || tableName.isEmpty()) {
      throw new LoadAnalyzeInvalidPathException(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_INVALID_TABLE_NAME_ARG_IN_TSFILE_ARG_TABLE_NAME_MUST_NOT_BE_EMPTY_B3A84AA2,
              tableName,
              currentTsFilePath));
    }
  }

  public boolean isNeedDecode4DifferentTimeColumn() {
    return needDecode4DifferentTimeColumn.get();
  }

  private org.apache.tsfile.file.metadata.TableSchema resolveTableSchemaFromCache(
      final String tableName) {
    final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName, false);
    return Objects.isNull(table)
        ? null
        : TsFileTableSchemaUtil.toTsFileTableSchemaNoAttribute(table);
  }

  private static boolean isTimeOnlyTableSchema(
      final org.apache.tsfile.file.metadata.TableSchema schema) {
    return Objects.isNull(schema.getColumnSchemas()) || schema.getColumnSchemas().isEmpty();
  }

  private void autoCreateTableDatabaseIfAbsent(final String database) throws LoadAnalyzeException {
    validateDatabaseName(database);
    if (DataNodeTableCache.getInstance().isDatabaseExist(database)) {
      return;
    }

    if (!allowAutoCreateSchema) {
      throw new LoadAnalyzeMissingDatabaseException(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_THE_DATABASE_ARG_DOES_NOT_EXIST_AND_AUTO_CREATE_SCHEMA_IS_DISABLED_28F8D49A,
              database));
    }

    AuthorityChecker.getAccessControl()
        .checkCanCreateDatabase(context.getSession().getUserName(), database, context);
    final CreateDBTask task =
        new CreateDBTask(new TDatabaseSchema(database).setIsTableModel(true), true);
    try {
      final ListenableFuture<ConfigTaskResult> future =
          task.execute(ClusterConfigTaskExecutor.getInstance());
      final ConfigTaskResult result = future.get();
      if (result.getStatusCode().getStatusCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new LoadAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AUTO_CREATE_DATABASE_FAILED_S_STATUS_CODE_S_D8EB60FA,
                database,
                result.getStatusCode()));
      }
    } catch (final Exception e) {
      throw new LoadAnalyzeException(
          DataNodeQueryMessages.AUTO_CREATE_DATABASE_FAILED_BECAUSE + e.getMessage());
    }
  }

  private void verifyTableDataTypeAndGenerateTagColumnMapper(
      TableSchema fileSchema, TableSchema realSchema) throws LoadAnalyzeException {
    final int realTagColumnCount = realSchema.getTagColumns().size();
    final Map<Integer, Integer> tagColumnMapping =
        tableTagColumnMapper
            .computeIfAbsent(
                realSchema.getTableName(), k -> new Pair<>(realTagColumnCount, new HashMap<>()))
            .getRight();

    Map<String, Integer> tagColumnNameToIndex = new HashMap<>();
    for (int i = 0; i < realSchema.getTagColumns().size(); i++) {
      tagColumnNameToIndex.put(realSchema.getTagColumns().get(i).getName(), i);
    }
    Map<String, ColumnSchema> fieldColumnNameToSchema = new HashMap<>();
    for (ColumnSchema column : realSchema.getColumns()) {
      if (column.getColumnCategory() == TsTableColumnCategory.FIELD) {
        fieldColumnNameToSchema.put(column.getName(), column);
        if (column.getType().getTypeEnum() == TypeEnum.VARIANT) {
          final Map<String, Integer> indices =
              tableVariantColumnIndices.computeIfAbsent(
                  realSchema.getTableName(), key -> new LinkedHashMap<>());
          indices.put(column.getName(), indices.size());
        }
      }
    }

    int tagColumnIndex = 0;
    for (ColumnSchema fileColumn : fileSchema.getColumns()) {
      if (fileColumn.getColumnCategory() == TsTableColumnCategory.TAG) {
        Integer realIndex = tagColumnNameToIndex.get(fileColumn.getName());
        if (realIndex != null) {
          tagColumnMapping.put(tagColumnIndex++, realIndex);
        } else {
          throw new LoadAnalyzeException(
              String.format(
                  DataNodeQueryMessages
                      .QUERY_EXCEPTION_TAG_COLUMN_S_IN_TSFILE_IS_NOT_FOUND_IN_IOTDB_TABLE_S_12E8C1EF,
                  fileColumn.getName(),
                  realSchema.getTableName()));
        }
      } else if (fileColumn.getColumnCategory() == TsTableColumnCategory.FIELD) {
        ColumnSchema realColumn = fieldColumnNameToSchema.get(fileColumn.getName());
        if (realColumn != null && !fileColumn.getType().equals(realColumn.getType())) {
          final TSDataType realDataType =
              TSDataType.valueOf(realColumn.getType().getTypeEnum().name());
          final TSDataType fileDataType =
              TSDataType.valueOf(fileColumn.getType().getTypeEnum().name());
          // VARIANT conversion is validated per value during tablet conversion. A column-level
          // comparison cannot reject a compatible physical type before that conversion runs.
          if (realDataType != TSDataType.VARIANT
              && fileDataType != TSDataType.VARIANT
              && !realDataType.isCompatible(fileDataType)) {
            final String message =
                String.format(
                    DataNodeQueryMessages
                        .MESSAGE_DATA_TYPE_MISMATCH_FOR_COLUMN_ARG_IN_TABLE_ARG_TYPE_IN_TSFILE_ARG_TYPE_IN_IOTDB_ARG_ECAD0C63,
                    fileColumn.getName(),
                    realSchema.getTableName(),
                    fileColumn.getType(),
                    realColumn.getType());
            if (shouldVerifyDataType) {
              throw new LoadAnalyzeTypeMismatchException(message);
            }
            if (LOGGER.isDebugEnabled()) {
              LOGGER.debug(message);
            }
          }
        } else if (LOGGER.isDebugEnabled() && realColumn == null) {
          LOGGER.debug(
              DataNodeQueryMessages
                  .COLUMN_ARG_IN_TABLE_ARG_IS_NOT_FOUND_IN_IOTDB_WHILE_LOADING_TSFILE,
              fileColumn.getName(),
              realSchema.getTableName());
        }
      }
    }
    updateTableTagColumnMapperMemoryUsageSizeInBytes();
  }

  private void updateTableTagColumnMapperMemoryUsageSizeInBytes() {
    block.reduceMemoryUsage(tableTagColumnMapperMemoryUsageSizeInBytes);
    tableTagColumnMapperMemoryUsageSizeInBytes = 0;
    for (final Map.Entry<String, Pair<Integer, Map<Integer, Integer>>> entry :
        tableTagColumnMapper.entrySet()) {
      tableTagColumnMapperMemoryUsageSizeInBytes += computeStringMemUsage(entry.getKey());
      tableTagColumnMapperMemoryUsageSizeInBytes +=
          (4L + 4L * 2 * entry.getValue().getRight().size());
    }
    block.addMemoryUsage(tableTagColumnMapperMemoryUsageSizeInBytes);
  }

  public void setCurrentModificationsAndTimeIndex(
      TsFileResource resource, TsFileSequenceReader reader) throws IOException {
    clearModificationsAndTimeIndex();

    ModificationFile.readAllModifications(resource.getTsFile(), false)
        .forEach(
            modification ->
                currentModifications.append(modification.keyOfPatternTree(), modification));

    currentModificationsMemoryUsageSizeInBytes = currentModifications.ramBytesUsed();

    // If there are too many modifications, a larger memory block is needed to avoid frequent
    // flush.
    long newMemorySize =
        currentModificationsMemoryUsageSizeInBytes > ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES / 2
            ? currentModificationsMemoryUsageSizeInBytes + ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES
            : ANALYZE_SCHEMA_MEMORY_SIZE_IN_BYTES;
    block.forceResize(newMemorySize);
    block.addMemoryUsage(currentModificationsMemoryUsageSizeInBytes);

    // No need to build device time index if there are no modifications
    if (!currentModifications.isEmpty() && resource.resourceFileExists()) {
      final AtomicInteger deviceCount = new AtomicInteger();
      reader
          .getAllDevicesIteratorWithIsAligned()
          .forEachRemaining(o -> deviceCount.getAndIncrement());

      currentTimeIndex = resource.getTimeIndex();
      if (currentTimeIndex instanceof FileTimeIndex) {
        currentTimeIndex = resource.buildDeviceTimeIndex();
      }
      currentTimeIndexMemoryUsageSizeInBytes = currentTimeIndex.calculateRamSize();
      block.addMemoryUsage(currentTimeIndexMemoryUsageSizeInBytes);
    }
  }

  public void setCurrentTimeIndex(final ITimeIndex timeIndex) {
    this.currentTimeIndex = timeIndex;
  }

  public void close() {
    clearDevices();
    clearTagColumnMapper();
    clearModificationsAndTimeIndex();
    verifiedTables.clear();

    block.close();

    currentBatchTable2Devices = null;
    tableTagColumnMapper = null;
    needDecode4DifferentTimeColumn.set(false);
  }

  private void clearDevices() {
    currentBatchTable2Devices.clear();
    currentBatchDeviceColumnTypes.clear();
    block.reduceMemoryUsage(batchTable2DevicesMemoryUsageSizeInBytes);
    batchTable2DevicesMemoryUsageSizeInBytes = 0;
    currentBatchDevicesCount = 0;
  }

  private void clearModificationsAndTimeIndex() {
    currentModifications = PatternTreeMapFactory.getModsPatternTreeMap();
    currentTimeIndex = null;
    block.reduceMemoryUsage(currentModificationsMemoryUsageSizeInBytes);
    block.reduceMemoryUsage(currentTimeIndexMemoryUsageSizeInBytes);
    currentModificationsMemoryUsageSizeInBytes = 0;
    currentTimeIndexMemoryUsageSizeInBytes = 0;
  }

  public void clearTagColumnMapper() {
    tableTagColumnMapper.clear();
    block.reduceMemoryUsage(tableTagColumnMapperMemoryUsageSizeInBytes);
    tableTagColumnMapperMemoryUsageSizeInBytes = 0;
  }
}
