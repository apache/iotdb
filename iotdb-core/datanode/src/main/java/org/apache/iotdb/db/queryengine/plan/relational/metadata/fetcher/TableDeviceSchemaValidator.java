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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateOrUpdateDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.schemaengine.schemaregion.variantcolumn.VariantColumnUpdateSerde;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Constants;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;

public class TableDeviceSchemaValidator {
  private final SqlParser relationSqlParser = new SqlParser();

  private static final Logger LOGGER = LoggerFactory.getLogger(TableDeviceSchemaValidator.class);

  private final Coordinator coordinator = Coordinator.getInstance();

  private final TableDeviceSchemaFetcher fetcher = TableDeviceSchemaFetcher.getInstance();

  private TableDeviceSchemaValidator() {
    // do nothing
  }

  private static class TableDeviceSchemaValidatorHolder {
    private static final TableDeviceSchemaValidator INSTANCE = new TableDeviceSchemaValidator();
  }

  public static TableDeviceSchemaValidator getInstance() {
    return TableDeviceSchemaValidatorHolder.INSTANCE;
  }

  public void validateDeviceSchema(
      final ITableDeviceSchemaValidation schemaValidation, final MPPQueryContext context) {
    // High-cost operations, shall only be called once
    final List<Object[]> deviceIdList = schemaValidation.getDeviceIdList();
    final List<String> attributeKeyList = schemaValidation.getAttributeColumnNameList();
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final List<String> variantColumnNameList = schemaValidation.getVariantColumnNameList();
    final TableDeviceSchemaCache.AttributeAndVariantColumnInfo attributeAndVariantColumnInfo =
        cache.getAttributeAndVariantColumnInfo(
            schemaValidation.getDatabase(), schemaValidation.getTableName());
    final boolean tableHasAttributeColumns = attributeAndVariantColumnInfo.hasAttributeColumn();
    // Total number of variant columns of the table
    final int variantColumnNum = attributeAndVariantColumnInfo.getVariantColumnSize();
    final Map<String, Integer> variantColumnIndexMap =
        attributeAndVariantColumnInfo.getVariantColumnIndexMap();

    // Indices of the variant columns written by this statement in table order, aligned with
    // variantColumnNameList; the cache is queried for only these columns
    final List<Integer> variantColumnIndices =
        resolveVariantColumnIndices(
            variantColumnNameList, variantColumnIndexMap, schemaValidation.getTableName());
    // Concrete types of the variant columns written by each device, aligned with
    // variantColumnNameList; null means the column is not written for the device
    final List<TSDataType[]> variantColumnTypeList = schemaValidation.getVariantColumnTypeList();

    // In normal inserts, null attributes mean no-op. Raw null is reserved for explicit clears.
    final List<Object[]> attributeValueList =
        normalizeNullAttributeValuesForInsert(schemaValidation.getAttributeValueList());

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.VALIDATING_DEVICE_SCHEMA_ARG_ARG_AND_OTHER_ARG_DEVICES,
          schemaValidation.getTableName(),
          Arrays.toString(deviceIdList.get(0)),
          deviceIdList.size() - 1);
    }
    // 1. Classify devices whose cached schema snapshot is incomplete.
    ValidateResult validateResult =
        findDevicesToFetch(
            schemaValidation,
            deviceIdList,
            tableHasAttributeColumns,
            variantColumnNameList,
            variantColumnIndices);
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.DEVICES_ARE_MISSING, validateResult.missingDeviceIndexList.size());
    }

    // 2. Fetch the schema of the incomplete devices, keeping the snapshots of the complete ones.
    if (!validateResult.missingDeviceIndexList.isEmpty()) {
      validateResult = fetchDeviceSchema(schemaValidation, validateResult, context, deviceIdList);
    }

    // 3. Validate all devices in one pass, collecting the devices to create or update with their
    // variant column types to bind.
    validateResult =
        validateDeviceSnapshots(
            schemaValidation,
            validateResult,
            deviceIdList,
            attributeKeyList,
            attributeValueList,
            variantColumnNameList,
            variantColumnIndices,
            variantColumnNum,
            variantColumnTypeList);

    if (!validateResult.createOrUpdateDeviceIdList.isEmpty()) {
      // Table variant column names in TsTable variant order, carried by the second RPC
      final List<String> variantColumnNames =
          resolveVariantColumnNames(variantColumnIndexMap, variantColumnNum);
      autoCreateOrUpdateDeviceSchema(
          schemaValidation,
          validateResult,
          context,
          attributeKeyList,
          variantColumnIndices,
          variantColumnIndexMap,
          variantColumnNum,
          variantColumnNames);
    }

    if (!tableHasAttributeColumns && (context == null || !context.isTestInsert())) {
      validateResult.missingDeviceIndexList.forEach(
          deviceIndex ->
              cache.putNoAttributeSchema(
                  schemaValidation.getDatabase(),
                  convertTagValuesToDeviceID(
                      schemaValidation.getTableName(), (String[]) deviceIdList.get(deviceIndex))));
    }
  }

  // Classifies devices whose cached schema snapshot is incomplete and thus need a full fetch.
  private ValidateResult findDevicesToFetch(
      final ITableDeviceSchemaValidation schemaValidation,
      final List<Object[]> deviceIdList,
      final boolean tableHasAttributeColumns,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices) {
    final ValidateResult result = new ValidateResult();
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final String database = schemaValidation.getDatabase();
    final String tableName = schemaValidation.getTableName();

    for (int i = 0, size = deviceIdList.size(); i < size; i++) {
      final Pair<Map<String, Binary>, List<TSDataType>> cached =
          cache.getAttributeAndVariantType(
              database,
              convertTagValuesToDeviceID(tableName, (String[]) deviceIdList.get(i)),
              tableHasAttributeColumns,
              variantColumnIndices);
      if (cached == null
          || cached.getLeft() == null
          || cached.getRight() == null
          || cached.getRight().contains(null)) {
        // Device-level miss, or the cached attribute / variant info is outdated or missing
        result.missingDeviceIndexList.add(i);
      } else {
        final Map<String, TSDataType> variantTypes = new HashMap<>(variantColumnNameList.size());
        for (int k = 0; k < variantColumnNameList.size(); k++) {
          variantTypes.put(variantColumnNameList.get(k), cached.getRight().get(k));
        }
        result.deviceSnapshotMap.put(i, new Pair<>(cached.getLeft(), variantTypes));
      }
    }
    return result;
  }

  // Fetches the full schema of the devices classified in the first phase.
  private ValidateResult fetchDeviceSchema(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult previousValidateResult,
      final MPPQueryContext context,
      final List<Object[]> deviceIdList) {
    final Map<IDeviceID, Pair<Map<String, Binary>, Map<String, TSDataType>>> fetchedDeviceSchema =
        fetcher.fetchMissingDeviceSchemaForDataInsertion(
            new FetchDevice(
                schemaValidation.getDatabase(),
                schemaValidation.getTableName(),
                previousValidateResult.missingDeviceIndexList.stream()
                    .map(deviceIdList::get)
                    .collect(Collectors.toList())),
            context);

    final ValidateResult result = new ValidateResult();
    result.deviceSnapshotMap.putAll(previousValidateResult.deviceSnapshotMap);
    for (final int index : previousValidateResult.missingDeviceIndexList) {
      final Pair<Map<String, Binary>, Map<String, TSDataType>> snapshot =
          fetchedDeviceSchema.get(
              convertTagValuesToDeviceID(
                  schemaValidation.getTableName(), (String[]) deviceIdList.get(index)));
      if (snapshot == null) {
        result.missingDeviceIndexList.add(index);
      } else {
        result.deviceSnapshotMap.put(index, snapshot);
      }
    }
    return result;
  }

  // Lists the table's variant column names in TsTable variant column order
  private static List<String> resolveVariantColumnNames(
      final Map<String, Integer> variantColumnIndexMap, final int variantColumnNum) {
    if (variantColumnNum == 0) {
      return Collections.emptyList();
    }
    final String[] variantColumnNames = new String[variantColumnNum];
    variantColumnIndexMap.forEach((columnName, index) -> variantColumnNames[index] = columnName);
    return Arrays.asList(variantColumnNames);
  }

  // Maps the variant columns written by the statement to their indices in the table's variant
  // column order, aligned with variantColumnNameList.
  private static List<Integer> resolveVariantColumnIndices(
      final List<String> variantColumnNameList,
      final Map<String, Integer> variantColumnIndexMap,
      final String tableName) {
    if (variantColumnNameList.isEmpty()) {
      return Collections.emptyList();
    }
    final List<Integer> variantColumnIndices = new ArrayList<>(variantColumnNameList.size());
    for (final String variantColumnName : variantColumnNameList) {
      final Integer index = variantColumnIndexMap.get(variantColumnName);
      if (Objects.isNull(index)) {
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_COLUMN_ARG_IS_NOT_A_VARIANT_COLUMN_OF_TABLE_ARG_929B64B3,
                variantColumnName,
                tableName));
      }
      variantColumnIndices.add(index);
    }
    return variantColumnIndices;
  }

  // Validates all devices in one pass: missing devices are collected for creation, complete
  // snapshots are checked against the written attribute values and variant types; devices to
  // create or update are assembled with their variant column types to bind.
  private ValidateResult validateDeviceSnapshots(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult previousValidateResult,
      final List<Object[]> deviceIdList,
      final List<String> attributeKeyList,
      final List<Object[]> attributeValueList,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices,
      final int variantColumnNum,
      final List<TSDataType[]> variantColumnTypeList) {
    final ValidateResult result = new ValidateResult();
    result.missingDeviceIndexList.addAll(previousValidateResult.missingDeviceIndexList);
    result.deviceSnapshotMap.putAll(previousValidateResult.deviceSnapshotMap);
    for (int i = 0, deviceCount = deviceIdList.size(); i < deviceCount; i++) {
      final Pair<Map<String, Binary>, Map<String, TSDataType>> snapshot =
          previousValidateResult.deviceSnapshotMap.get(i);
      final TSDataType[] variantColumnTypesToBind = new TSDataType[variantColumnNum];
      final boolean needCreateOrUpdate;
      if (snapshot == null) {
        // Device does not exist yet: create it and bind all variant columns written for it
        fillVariantColumnTypesToBind(
            variantColumnTypesToBind,
            i,
            variantColumnNameList,
            variantColumnIndices,
            variantColumnTypeList);
        needCreateOrUpdate = true;
      } else {
        final boolean attributeUpdate =
            isAttributeUpdateRequired(
                attributeKeyList, attributeValueList.get(i), snapshot.getLeft());
        final boolean variantUpdate =
            !variantColumnNameList.isEmpty()
                && validateVariantColumns(
                    schemaValidation,
                    i,
                    snapshot.getRight(),
                    variantColumnNameList,
                    variantColumnIndices,
                    variantColumnTypeList,
                    variantColumnTypesToBind);
        needCreateOrUpdate = attributeUpdate || variantUpdate;
      }
      if (needCreateOrUpdate) {
        result.createOrUpdateDeviceIdList.add(deviceIdList.get(i));
        result.createOrUpdateDeviceIndexList.add(i);
        result.createOrUpdateAttributeValueList.add(attributeValueList.get(i));
        result.variantColumnTypesToBind.add(variantColumnTypesToBind);
      }
    }
    return result;
  }

  // Validates the concrete types written to the variant columns of one device against the bound
  // types in the snapshot, fills the types to bind for unbound slots and returns whether any slot
  // needs binding.
  private static boolean validateVariantColumns(
      final ITableDeviceSchemaValidation schemaValidation,
      final int deviceIndex,
      final Map<String, TSDataType> variantTypes,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices,
      final List<TSDataType[]> variantColumnTypeList,
      final TSDataType[] variantColumnTypesToBind) {
    final TSDataType[] parserTypes = variantColumnTypeList.get(deviceIndex);
    if (Objects.isNull(parserTypes)) {
      return false;
    }

    boolean needBind = false;
    for (int k = 0; k < variantColumnNameList.size(); k++) {
      final TSDataType parserType = parserTypes[k];
      if (Objects.isNull(parserType)) {
        // The variant column is not written for this device
        continue;
      }
      final TSDataType boundType = variantTypes.get(variantColumnNameList.get(k));
      if (Objects.isNull(boundType) || boundType == TSDataType.UNKNOWN) {
        // Confirmed unbound slot needs binding
        needBind = true;
        variantColumnTypesToBind[variantColumnIndices.get(k)] = parserType;
      } else if (boundType.isCompatible(parserType)) {
        schemaValidation.setVariantColumnType(deviceIndex, k, boundType);
      } else {
        schemaValidation.markVariantColumnTypeMismatch(
            deviceIndex,
            k,
            variantColumnTypeMismatchException(
                schemaValidation,
                deviceIndex,
                variantColumnNameList.get(k),
                parserType,
                boundType));
      }
    }
    return needBind;
  }

  // All variant columns written for a new device shall be bound
  private static void fillVariantColumnTypesToBind(
      final TSDataType[] variantColumnTypesToBind,
      final int deviceIndex,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices,
      final List<TSDataType[]> variantColumnTypeList) {
    if (variantColumnNameList.isEmpty()) {
      return;
    }
    final TSDataType[] parserTypes = variantColumnTypeList.get(deviceIndex);
    if (Objects.isNull(parserTypes)) {
      return;
    }
    for (int k = 0, size = variantColumnNameList.size(); k < size; k++) {
      final TSDataType parserType = parserTypes[k];
      if (Objects.nonNull(parserType)) {
        variantColumnTypesToBind[variantColumnIndices.get(k)] = parserType;
      }
    }
  }

  static boolean isAttributeUpdateRequired(
      final List<String> attributeKeyList,
      final Object[] deviceAttributeValueList,
      final Map<String, Binary> attributeMap) {
    for (int j = 0, size = attributeKeyList.size(); j < size; j++) {
      final Object inputValue =
          deviceAttributeValueList.length > j ? deviceAttributeValueList[j] : null;
      if (inputValue == null || inputValue == Constants.NONE) {
        continue;
      }
      if (!Objects.equals(attributeMap.get(attributeKeyList.get(j)), inputValue)) {
        return true;
      }
    }
    return false;
  }

  private List<Object[]> normalizeNullAttributeValuesForInsert(
      final List<Object[]> attributeValueList) {
    List<Object[]> result = null;
    for (int i = 0; i < attributeValueList.size(); i++) {
      final Object[] deviceAttributeValueList = attributeValueList.get(i);
      final Object[] normalizedAttributeValueList =
          normalizeNullAttributeValuesForInsert(deviceAttributeValueList);
      if (result != null) {
        result.add(normalizedAttributeValueList);
      } else if (normalizedAttributeValueList != deviceAttributeValueList) {
        result = new ArrayList<>(attributeValueList.size());
        for (int j = 0; j < i; j++) {
          result.add(attributeValueList.get(j));
        }
        result.add(normalizedAttributeValueList);
      }
    }
    return result == null ? attributeValueList : result;
  }

  private Object[] normalizeNullAttributeValuesForInsert(final Object[] deviceAttributeValueList) {
    for (int i = 0; i < deviceAttributeValueList.length; i++) {
      if (deviceAttributeValueList[i] == null) {
        final Object[] result =
            Arrays.copyOf(deviceAttributeValueList, deviceAttributeValueList.length);
        for (int j = i; j < result.length; j++) {
          if (result[j] == null) {
            result[j] = Constants.NONE;
          }
        }
        return result;
      }
    }
    return deviceAttributeValueList;
  }

  private void autoCreateOrUpdateDeviceSchema(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult validateResult,
      final MPPQueryContext context,
      final List<String> attributeKeyList,
      final List<Integer> variantColumnIndices,
      final Map<String, Integer> variantColumnIndexMap,
      final int variantColumnNum,
      final List<String> variantColumnNames) {
    if (context != null) {
      context.checkSchemaModificationAllowed();
    }
    final ExecutionResult executionResult =
        coordinator.executeForTableModel(
            new CreateOrUpdateDevice(
                schemaValidation.getDatabase(),
                schemaValidation.getTableName(),
                validateResult.createOrUpdateDeviceIdList,
                attributeKeyList,
                validateResult.createOrUpdateAttributeValueList,
                variantColumnNum,
                variantColumnNames,
                validateResult.variantColumnTypesToBind),
            relationSqlParser,
            SessionManager.getInstance().getCurrSession(),
            SessionManager.getInstance().requestQueryId(),
            context == null
                ? SessionManager.getInstance()
                    .getSessionInfo(SessionManager.getInstance().getCurrSession())
                : context.getSession(),
            DataNodeQueryMessages
                .MESSAGE_CREATE_DEVICE_OR_UPDATE_DEVICE_ATTRIBUTE_FOR_INSERT_BFA7C2DA,
            LocalExecutionPlanner.getInstance().metadata,
            // Never timeout for write statement
            Long.MAX_VALUE,
            false,
            false);
    if (executionResult.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new IoTDBRuntimeException(
          executionResult.status.getMessage(), executionResult.status.getCode());
    }
    if (executionResult.status.isSetResponseData()) {
      applyVariantColumnUpdateResults(
          schemaValidation,
          validateResult,
          executionResult.status.getResponseData(),
          variantColumnIndices,
          variantColumnIndexMap,
          variantColumnNum);
    }
  }

  private static void applyVariantColumnUpdateResults(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult validateResult,
      final byte[] responseData,
      final List<Integer> variantColumnIndices,
      final Map<String, Integer> variantColumnIndexMap,
      final int variantColumnNum) {
    final Map<List<String>, Map<String, TSDataType>> corrections =
        VariantColumnUpdateSerde.deserialize(responseData);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final String database = schemaValidation.getDatabase();
    final String tableName = schemaValidation.getTableName();
    final List<String> variantColumnNameList = schemaValidation.getVariantColumnNameList();
    final List<Integer> allVariantIndices = new ArrayList<>(variantColumnNum);
    for (int i = 0; i < variantColumnNum; i++) {
      allVariantIndices.add(i);
    }
    for (int p = 0, size = validateResult.createOrUpdateDeviceIdList.size(); p < size; p++) {
      final Object[] rawDeviceId = validateResult.createOrUpdateDeviceIdList.get(p);
      final IDeviceID deviceID = convertTagValuesToDeviceID(tableName, (String[]) rawDeviceId);
      final int deviceIndex = validateResult.createOrUpdateDeviceIndexList.get(p);
      final TSDataType[] variantColumnTypesToBind = validateResult.variantColumnTypesToBind.get(p);
      final Map<String, TSDataType> correction = corrections.get(deviceIdKey(rawDeviceId));
      if (correction != null) {
        // Another writer bound a different type concurrently, so the SchemaRegion result overrides
        // the submitted types
        if (variantColumnNum > 0) {
          final List<TSDataType> tableOrderTypes =
              new ArrayList<>(Collections.nCopies(variantColumnNum, TSDataType.UNKNOWN));
          correction.forEach(
              (columnName, boundType) -> {
                final Integer tableIndex = variantColumnIndexMap.get(columnName);
                if (Objects.nonNull(tableIndex) && Objects.nonNull(boundType)) {
                  tableOrderTypes.set(tableIndex, boundType);
                }
              });
          cache.updateVarColumnType(database, deviceID, tableOrderTypes);
        }
        revalidateVariantColumns(
            schemaValidation,
            deviceIndex,
            variantColumnTypesToBind,
            correction,
            variantColumnNameList,
            variantColumnIndices);
      } else if (variantColumnNum > 0
          && validateResult.deviceSnapshotMap.get(deviceIndex) != null) {
        // The submitted types are bound as requested; merge them into the local cache
        updateCacheWithBoundTypes(
            cache,
            database,
            deviceID,
            cache.getVarColumnType(database, deviceID, allVariantIndices),
            variantColumnTypesToBind,
            variantColumnNum);
      }
    }
  }

  // Merges the submitted types into the cached full type array of a device that already existed
  private static void updateCacheWithBoundTypes(
      final TableDeviceSchemaCache cache,
      final String database,
      final IDeviceID deviceID,
      final List<TSDataType> cachedTypes,
      final TSDataType[] variantColumnTypesToBind,
      final int variantColumnNum) {
    if (cachedTypes == null || cachedTypes.size() != variantColumnNum) {
      return;
    }
    final List<TSDataType> tableOrderTypes = new ArrayList<>(variantColumnNum);
    boolean hasSubmittedType = false;
    for (int i = 0; i < variantColumnNum; i++) {
      final TSDataType submittedType = variantColumnTypesToBind[i];
      if (submittedType != null) {
        hasSubmittedType = true;
        tableOrderTypes.add(submittedType);
      } else {
        final TSDataType cachedType = cachedTypes.get(i);
        if (cachedType == null) {
          // The cached snapshot does not cover this slot, do not mark it as unbound
          return;
        }
        tableOrderTypes.add(cachedType);
      }
    }
    if (hasSubmittedType) {
      cache.updateVarColumnType(database, deviceID, tableOrderTypes);
    }
  }

  // Revalidates the variant slots that were unbound before this request against the latest bound
  // types returned by the SchemaRegion
  private static void revalidateVariantColumns(
      final ITableDeviceSchemaValidation schemaValidation,
      final int deviceIndex,
      final TSDataType[] variantColumnTypesToBind,
      final Map<String, TSDataType> latestTypes,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices) {
    for (int k = 0, size = variantColumnNameList.size(); k < size; k++) {
      final TSDataType parserType = variantColumnTypesToBind[variantColumnIndices.get(k)];
      if (Objects.isNull(parserType)) {
        // The slot was already bound (or not written) before this request
        continue;
      }
      final String columnName = variantColumnNameList.get(k);
      final TSDataType boundType = latestTypes.get(columnName);
      if (Objects.isNull(boundType) || boundType == TSDataType.UNKNOWN) {
        continue;
      }
      if (boundType.isCompatible(parserType)) {
        schemaValidation.setVariantColumnType(deviceIndex, k, boundType);
      } else {
        schemaValidation.markVariantColumnTypeMismatch(
            deviceIndex,
            k,
            variantColumnTypeMismatchException(
                schemaValidation, deviceIndex, columnName, parserType, boundType));
      }
    }
  }

  private static SemanticException variantColumnTypeMismatchException(
      final ITableDeviceSchemaValidation schemaValidation,
      final int deviceIndex,
      final String columnName,
      final TSDataType incomingType,
      final TSDataType boundType) {
    final Object[] deviceId = schemaValidation.getDeviceIdList().get(deviceIndex);
    final StringBuilder devicePath = new StringBuilder(schemaValidation.getTableName());
    for (final Object segment : deviceId) {
      devicePath.append('.').append(segment);
    }
    return new SemanticException(
        String.format(
            DataNodeQueryMessages
                .INCOMPATIBLE_DATA_TYPE_OF_VARIANT_COLUMN_FOR_DEVICE_S_S_S_S_F4DE93F0,
            columnName,
            devicePath,
            incomingType,
            boundType),
        TSStatusCode.DATA_TYPE_MISMATCH.getStatusCode());
  }

  private static List<String> deviceIdKey(final Object[] deviceId) {
    final List<String> key = new ArrayList<>(deviceId.length);
    for (final Object segment : deviceId) {
      key.add(Objects.isNull(segment) ? null : segment.toString());
    }
    return key;
  }

  public static void checkObject4DeviceId(final Object[] deviceId) {
    throw new SemanticException(DataNodeQueryMessages.THE_OBJECT_TYPE_COLUMN_IS_NOT_SUPPORTED);
  }

  private static class ValidateResult {
    // Devices that need a full fetch: device-level miss, or cached attribute / variant info is
    // missing or outdated. After the fetch phase, only the devices that still do not exist remain.
    final List<Integer> missingDeviceIndexList = new ArrayList<>();
    // Complete schema snapshot of each device, keyed by device index: the attribute map and the
    // bound types of the variant columns (by column name)
    final Map<Integer, Pair<Map<String, Binary>, Map<String, TSDataType>>> deviceSnapshotMap =
        new LinkedHashMap<>();
    // Devices to create or update, aligned with createOrUpdateDeviceIndexList,
    // createOrUpdateAttributeValueList and variantColumnTypesToBind
    final List<Object[]> createOrUpdateDeviceIdList = new ArrayList<>();
    final List<Integer> createOrUpdateDeviceIndexList = new ArrayList<>();
    final List<Object[]> createOrUpdateAttributeValueList = new ArrayList<>();
    // Variant column types to bind per device, in table order
    final List<TSDataType[]> variantColumnTypesToBind = new ArrayList<>();
  }
}
