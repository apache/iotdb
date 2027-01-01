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

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.schema.table.TsTable;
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
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final List<String> variantColumnNameList = schemaValidation.getVariantColumnNameList();
    final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo =
        cache.getAttributeAndVariantColumnInfo(
            schemaValidation.getDatabase(), schemaValidation.getTableName());
    final boolean tableHasAttributeColumns = attributeAndVariantColumnInfo.hasAttributeColumn;

    // Indices of the variant columns written by this statement in table order, aligned with
    // variantColumnNameList; the cache is queried for only these columns
    final List<Integer> variantColumnIndices =
        variantColumnNameList.isEmpty()
            ? Collections.emptyList()
            : TableDeviceSchemaFetcher.resolveVariantColumnIndices(
                variantColumnNameList,
                attributeAndVariantColumnInfo.variantColumnIndexMap,
                columnName ->
                    new SemanticException(
                        String.format(
                            DataNodeQueryMessages
                                .EXCEPTION_COLUMN_ARG_IS_NOT_A_VARIANT_COLUMN_OF_TABLE_ARG_929B64B3,
                            columnName,
                            schemaValidation.getTableName())));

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
    final ValidateResult validateResult =
        new ValidateResult(
            deviceIdList.size(),
            !schemaValidation.getAttributeColumnNameList().isEmpty(),
            !variantColumnNameList.isEmpty());
    findDevicesToFetch(
        schemaValidation,
        validateResult,
        deviceIdList,
        variantColumnIndices,
        attributeAndVariantColumnInfo);
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.DEVICES_ARE_MISSING, validateResult.missingDeviceIndexList.size());
    }

    // 2. Fetch the schema of the incomplete devices, keeping the snapshots of the complete ones.
    if (!validateResult.missingDeviceIndexList.isEmpty()) {
      fetchDeviceSchema(schemaValidation, validateResult, context, deviceIdList);
    }

    // 3. Validate all devices in one pass, collecting the devices to create or update with their
    // variant column types to bind.
    validateDeviceSnapshots(
        schemaValidation,
        validateResult,
        deviceIdList,
        attributeValueList,
        variantColumnIndices,
        attributeAndVariantColumnInfo);

    if (validateResult.hasCreateOrUpdateDevice()) {
      autoCreateOrUpdateDeviceSchema(
          schemaValidation,
          validateResult,
          context,
          variantColumnIndices,
          attributeAndVariantColumnInfo);
    }

    // Must stay after autoCreateOrUpdateDeviceSchema: applying the conflict corrections there may
    // call setVariantColumnType again, and the validation should see the final bound types. It is
    // acceptable that the SchemaRegion has already been given the device info (attribute and
    // variant)
    // even though the row data does not get inserted.
    schemaValidation.validateVariantValues();

    if (!tableHasAttributeColumns && (context == null || !context.isTestInsert())) {
      validateResult.missingDeviceIndexList.forEach(
          deviceIndex ->
              cache.putNoAttributeSchema(
                  schemaValidation.getDatabase(),
                  convertTagValuesToDeviceID(
                      schemaValidation.getTableName(), (String[]) deviceIdList.get(deviceIndex))));
    }
  }

  // Classifies devices whose cached schema snapshot is incomplete and thus need a full fetch,
  // keeping the cached snapshots of the complete ones.
  private void findDevicesToFetch(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult validateResult,
      final List<Object[]> deviceIdList,
      final List<Integer> variantColumnIndices,
      final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo) {
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final String database = schemaValidation.getDatabase();
    final String tableName = schemaValidation.getTableName();
    final boolean tableHasAttributeColumns = attributeAndVariantColumnInfo.hasAttributeColumn;
    final boolean writesAttributes = validateResult.deviceAttributes != null;
    final boolean writesVariantColumns = validateResult.deviceVariantTypes != null;

    for (int i = 0, size = deviceIdList.size(); i < size; i++) {
      final IDeviceID deviceID =
          convertTagValuesToDeviceID(tableName, (String[]) deviceIdList.get(i));
      final Map<String, Binary> attributes =
          cache.getDeviceAttribute(database, deviceID, tableHasAttributeColumns);
      if (attributes == null) {
        // Device-level miss, or the cached attribute info is outdated
        validateResult.missingDeviceIndexList.add(i);
        continue;
      }
      if (writesVariantColumns) {
        final List<TSDataType> variantTypes =
            cache.getVarColumnType(database, deviceID, variantColumnIndices);
        if (variantTypes == null || variantTypes.contains(null)) {
          // The variant cache is not loaded or does not cover the written columns yet; a cached
          // UNKNOWN is kept because the binding request itself resolves an unbound slot
          validateResult.missingDeviceIndexList.add(i);
          continue;
        }
        validateResult.deviceVariantTypes.set(i, variantTypes);
      }
      if (writesAttributes) {
        validateResult.deviceAttributes.set(i, attributes);
      }
    }
  }

  // Fetches the full schema of the devices classified in the first phase.
  private void fetchDeviceSchema(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult result,
      final MPPQueryContext context,
      final List<Object[]> deviceIdList) {
    final String tableName = schemaValidation.getTableName();
    final Map<IDeviceID, Pair<Map<String, Binary>, Map<String, TSDataType>>> fetchedDeviceSchema =
        fetcher.fetchMissingDeviceSchemaForDataInsertion(
            new FetchDevice(
                schemaValidation.getDatabase(),
                tableName,
                result.missingDeviceIndexList.stream()
                    .map(deviceIdList::get)
                    .collect(Collectors.toList())),
            context);

    final List<Integer> stillMissingDeviceIndexList = new ArrayList<>();
    final List<String> variantColumnNameList =
        result.deviceVariantTypes != null
            ? schemaValidation.getVariantColumnNameList()
            : Collections.emptyList();
    for (final int index : result.missingDeviceIndexList) {
      final Pair<Map<String, Binary>, Map<String, TSDataType>> snapshot =
          fetchedDeviceSchema.get(
              convertTagValuesToDeviceID(tableName, (String[]) deviceIdList.get(index)));
      // schemaRegion lack of the device
      if (snapshot == null) {
        stillMissingDeviceIndexList.add(index);
        continue;
      }
      if (result.deviceAttributes != null) {
        result.deviceAttributes.set(index, snapshot.getLeft());
      }
      if (result.deviceVariantTypes != null) {
        result.deviceVariantTypes.set(
            index, toStatementOrder(snapshot.getRight(), variantColumnNameList));
      }
    }
    result.missingDeviceIndexList.clear();
    result.missingDeviceIndexList.addAll(stillMissingDeviceIndexList);
  }

  // Rewrites the fetched types keyed by column name into the statement's variant column order
  private static List<TSDataType> toStatementOrder(
      final Map<String, TSDataType> boundTypes, final List<String> variantColumnNameList) {
    final List<TSDataType> types = new ArrayList<>(variantColumnNameList.size());
    for (final String columnName : variantColumnNameList) {
      types.add(boundTypes.get(columnName));
    }
    return types;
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

  // Validates all devices before second rpc: missing devices are collected for creation, or update
  // device info
  private void validateDeviceSnapshots(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult validateResult,
      final List<Object[]> deviceIdList,
      final List<Object[]> attributeValueList,
      final List<Integer> variantColumnIndices,
      final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo) {
    final List<String> attributeKeyList = schemaValidation.getAttributeColumnNameList();
    final List<String> variantColumnNameList = schemaValidation.getVariantColumnNameList();
    final List<TSDataType[]> variantColumnTypeList = schemaValidation.getVariantColumnTypeList();
    final int variantColumnNum = attributeAndVariantColumnInfo.variantColumnIndexMap.size();

    // Devices that do not exist yet: create them and bind all variant columns written for them
    for (final int i : validateResult.missingDeviceIndexList) {
      validateResult.addCreateOrUpdateDevice(
          deviceIdList.get(i),
          i,
          attributeValueList.get(i),
          fillVariantColumnTypesToBind(
              variantColumnNum,
              i,
              variantColumnNameList,
              variantColumnIndices,
              variantColumnTypeList));
    }

    final List<Map<String, Binary>> deviceAttributes = validateResult.deviceAttributes;
    final List<List<TSDataType>> deviceVariantTypes = validateResult.deviceVariantTypes;
    if (deviceAttributes == null && deviceVariantTypes == null) {
      // Neither attribute nor variant columns are written: existing devices need nothing
      return;
    }
    // Existing devices: update attributes and bind variant columns when needed
    for (int i = 0, deviceCount = deviceIdList.size(); i < deviceCount; i++) {
      if (!validateResult.deviceExisted(i)) {
        // Still missing after the fetch phase, already created above
        continue;
      }
      final Map<String, Binary> attributeMap =
          deviceAttributes == null ? null : deviceAttributes.get(i);
      final List<TSDataType> variantTypes =
          deviceVariantTypes == null ? null : deviceVariantTypes.get(i);
      final boolean attributeUpdate =
          attributeMap != null
              && isAttributeUpdateRequired(
                  attributeKeyList, attributeValueList.get(i), attributeMap);
      final TSDataType[] variantColumnTypesToBind =
          validateVariantColumns(
              schemaValidation,
              i,
              variantColumnNum,
              variantTypes,
              variantColumnNameList,
              variantColumnIndices,
              variantColumnTypeList);
      if (attributeUpdate || variantColumnTypesToBind != null) {
        validateResult.addCreateOrUpdateDevice(
            deviceIdList.get(i), i, attributeValueList.get(i), variantColumnTypesToBind);
      }
    }
  }

  // Applies the bound types of the variant columns of one device to the write statement and
  // returns the types to bind, aligned with the table's variant columns, or null if no slot needs
  // binding. The array is materialized only when the first slot to bind is found.
  private static TSDataType[] validateVariantColumns(
      final ITableDeviceSchemaValidation schemaValidation,
      final int deviceIndex,
      final int variantColumnNum,
      final List<TSDataType> variantTypes,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices,
      final List<TSDataType[]> variantColumnTypeList) {
    if (variantColumnNameList.isEmpty()) {
      return null;
    }
    final TSDataType[] parserTypes = variantColumnTypeList.get(deviceIndex);
    if (Objects.isNull(parserTypes)) {
      return null;
    }

    TSDataType[] variantColumnTypesToBind = null;
    for (int k = 0; k < variantColumnNameList.size(); k++) {
      final TSDataType parserType = parserTypes[k];
      if (Objects.isNull(parserType)) {
        // The variant column is not written for this device
        continue;
      }
      final TSDataType boundType = variantTypes.get(k);
      if (Objects.isNull(boundType) || boundType == TSDataType.UNKNOWN) {
        // Confirmed unbound slot needs binding
        if (variantColumnTypesToBind == null) {
          variantColumnTypesToBind = new TSDataType[variantColumnNum];
        }
        variantColumnTypesToBind[variantColumnIndices.get(k)] = parserType;
      } else if (boundType != parserType) {
        // Pass the bound type back when it differs from the written type; the write path decides
        // whether to convert the value or report a failure
        schemaValidation.setVariantColumnType(deviceIndex, k, boundType);
      }
    }
    return variantColumnTypesToBind;
  }

  // Collects the variant column types to bind for a new device, aligned with the table's variant
  // columns, or null if the device binds no variant column
  private static TSDataType[] fillVariantColumnTypesToBind(
      final int variantColumnNum,
      final int deviceIndex,
      final List<String> variantColumnNameList,
      final List<Integer> variantColumnIndices,
      final List<TSDataType[]> variantColumnTypeList) {
    if (variantColumnNameList.isEmpty()) {
      return null;
    }
    final TSDataType[] parserTypes = variantColumnTypeList.get(deviceIndex);
    if (Objects.isNull(parserTypes)) {
      return null;
    }
    TSDataType[] variantColumnTypesToBind = null;
    for (int k = 0, size = variantColumnNameList.size(); k < size; k++) {
      final TSDataType parserType = parserTypes[k];
      if (Objects.nonNull(parserType)) {
        if (variantColumnTypesToBind == null) {
          variantColumnTypesToBind = new TSDataType[variantColumnNum];
        }
        variantColumnTypesToBind[variantColumnIndices.get(k)] = parserType;
      }
    }
    return variantColumnTypesToBind;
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
      final List<Integer> variantColumnIndices,
      final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo) {
    if (context != null) {
      context.checkSchemaModificationAllowed();
    }
    final int variantColumnNum = attributeAndVariantColumnInfo.variantColumnIndexMap.size();
    final List<String> variantColumnNames =
        resolveVariantColumnNames(
            attributeAndVariantColumnInfo.variantColumnIndexMap, variantColumnNum);
    final ExecutionResult executionResult =
        coordinator.executeForTableModel(
            new CreateOrUpdateDevice(
                schemaValidation.getDatabase(),
                schemaValidation.getTableName(),
                validateResult.createOrUpdateDeviceIdList,
                schemaValidation.getAttributeColumnNameList(),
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
    // The SchemaRegion only puts a payload into the success status when some device conflicts, so
    // an absent subStatus means an empty set of corrections
    applyVariantColumnUpdateResults(
        schemaValidation,
        validateResult,
        executionResult.status.isSetSubStatus()
            ? executionResult.status.getSubStatus()
            : Collections.emptyList(),
        variantColumnIndices,
        attributeAndVariantColumnInfo,
        context == null || !context.isTestInsert());
  }

  // Second-RPC (CreateOrUpdateDevice) backfill: conflict corrections returned by the SchemaRegion
  // override the submitted types in the local cache, while the other submitted types are merged
  // into the cached snapshot the device had before the RPC (or the all-UNKNOWN baseline for a
  // newly created device)
  private static void applyVariantColumnUpdateResults(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult validateResult,
      final List<TSStatus> statusesWithData,
      final List<Integer> variantColumnIndices,
      final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo,
      final boolean updateCache) {
    final Map<IDeviceID, Map<String, TSDataType>> corrections =
        statusesWithData.stream()
            .filter(TSStatus::isSetResponseData)
            .map(status -> VariantColumnUpdateSerde.deserialize(status.getResponseData()))
            .flatMap(map -> map.entrySet().stream())
            .collect(
                Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (left, right) -> right));

    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final String database = schemaValidation.getDatabase();
    final String tableName = schemaValidation.getTableName();
    final int variantColumnNum = attributeAndVariantColumnInfo.variantColumnIndexMap.size();
    final List<Integer> allVariantIndices = new ArrayList<>(variantColumnNum);
    for (int i = 0; i < variantColumnNum; i++) {
      allVariantIndices.add(i);
    }
    for (int p = 0, size = validateResult.createOrUpdateDeviceIdList.size(); p < size; p++) {
      final Object[] rawDeviceId = validateResult.createOrUpdateDeviceIdList.get(p);
      final IDeviceID deviceID = convertTagValuesToDeviceID(tableName, (String[]) rawDeviceId);
      final int deviceIndex = validateResult.createOrUpdateDeviceIndexList.get(p);
      final TSDataType[] variantColumnTypesToBind = validateResult.variantColumnTypesToBind.get(p);
      final Map<String, TSDataType> correction = corrections.get(deviceID);
      if (correction != null) {
        // Another writer bound a different type concurrently, so the SchemaRegion result overrides
        // the submitted types
        if (variantColumnNum > 0 && updateCache) {
          cache.updateVarColumnType(
              database, deviceID, attributeAndVariantColumnInfo.tableVersion, correction);
        }
        revalidateVariantColumns(
            schemaValidation,
            deviceIndex,
            variantColumnTypesToBind,
            correction,
            variantColumnIndices);
      } else if (variantColumnNum > 0 && variantColumnTypesToBind != null && updateCache) {
        // The submitted types are bound as requested; merge them into the local cache. A newly
        // created device has no cached snapshot yet, so its unsubmitted slots are unbound.
        updateCacheWithBoundTypes(
            cache,
            database,
            deviceID,
            attributeAndVariantColumnInfo,
            validateResult.deviceExisted(deviceIndex)
                ? cache.getVarColumnType(database, deviceID, allVariantIndices)
                : new ArrayList<>(Collections.nCopies(variantColumnNum, TSDataType.UNKNOWN)),
            variantColumnTypesToBind);
      }
    }
  }

  // Merges the submitted types into the cached full type array of a device that already existed
  private static void updateCacheWithBoundTypes(
      final TableDeviceSchemaCache cache,
      final String database,
      final IDeviceID deviceID,
      final TsTable.AttributeAndVariantInfo attributeAndVariantColumnInfo,
      final List<TSDataType> cachedTypes,
      final TSDataType[] variantColumnTypesToBind) {
    final int variantColumnNum = attributeAndVariantColumnInfo.variantColumnIndexMap.size();
    if (cachedTypes == null || cachedTypes.size() != variantColumnNum) {
      return;
    }
    final Map<String, Integer> variantColumnIndexMap =
        attributeAndVariantColumnInfo.variantColumnIndexMap;
    final Map<String, TSDataType> mergedTypes = new HashMap<>(variantColumnIndexMap.size());
    boolean hasSubmittedType = false;
    for (final Map.Entry<String, Integer> entry : variantColumnIndexMap.entrySet()) {
      final int index = entry.getValue();
      final TSDataType submittedType = variantColumnTypesToBind[index];
      if (submittedType != null) {
        hasSubmittedType = true;
        mergedTypes.put(entry.getKey(), submittedType);
      } else {
        final TSDataType cachedType = cachedTypes.get(index);
        if (cachedType == null) {
          // The cached snapshot does not cover this slot, do not mark it as unbound
          return;
        }
        mergedTypes.put(entry.getKey(), cachedType);
      }
    }
    if (hasSubmittedType) {
      cache.updateVarColumnType(
          database, deviceID, attributeAndVariantColumnInfo.tableVersion, mergedTypes);
    }
  }

  // Applies the latest bound types returned by the SchemaRegion to the variant slots that were
  // unbound before this request
  private static void revalidateVariantColumns(
      final ITableDeviceSchemaValidation schemaValidation,
      final int deviceIndex,
      final TSDataType[] variantColumnTypesToBind,
      final Map<String, TSDataType> latestTypes,
      final List<Integer> variantColumnIndices) {
    final List<String> variantColumnNameList = schemaValidation.getVariantColumnNameList();
    for (int k = 0, size = variantColumnNameList.size(); k < size; k++) {
      final TSDataType parserType = variantColumnTypesToBind[variantColumnIndices.get(k)];
      if (Objects.isNull(parserType)) {
        // The slot was already bound (or not written) before this request
        continue;
      }
      final String columnName = variantColumnNameList.get(k);
      final TSDataType boundType = latestTypes.get(columnName);
      if (Objects.isNull(boundType) || boundType == TSDataType.UNKNOWN || boundType == parserType) {
        continue;
      }
      // Pass the bound type back when it differs from the written type; the write path decides
      // whether to convert the value or report a failure
      schemaValidation.setVariantColumnType(deviceIndex, k, boundType);
    }
  }

  public static void checkObject4DeviceId(final Object[] deviceId) {
    throw new SemanticException(DataNodeQueryMessages.THE_OBJECT_TYPE_COLUMN_IS_NOT_SUPPORTED);
  }

  private static class ValidateResult {
    final List<Integer> missingDeviceIndexList = new ArrayList<>();
    // Per-device snapshots, allocated only for the column kinds the statement writes; a null
    // element means the device does not exist yet
    final List<Map<String, Binary>> deviceAttributes;
    final List<List<TSDataType>> deviceVariantTypes;
    // Created together on the first device to create or update
    List<Object[]> createOrUpdateDeviceIdList;
    List<Integer> createOrUpdateDeviceIndexList;
    List<Object[]> createOrUpdateAttributeValueList;
    List<TSDataType[]> variantColumnTypesToBind;

    ValidateResult(
        final int deviceCount, final boolean writesAttributes, final boolean writesVariantColumns) {
      deviceAttributes =
          writesAttributes ? new ArrayList<>(Collections.nCopies(deviceCount, null)) : null;
      deviceVariantTypes =
          writesVariantColumns ? new ArrayList<>(Collections.nCopies(deviceCount, null)) : null;
    }

    boolean deviceExisted(final int deviceIndex) {
      return (deviceAttributes != null && deviceAttributes.get(deviceIndex) != null)
          || (deviceVariantTypes != null && deviceVariantTypes.get(deviceIndex) != null);
    }

    boolean hasCreateOrUpdateDevice() {
      return createOrUpdateDeviceIdList != null;
    }

    void addCreateOrUpdateDevice(
        final Object[] deviceId,
        final int deviceIndex,
        final Object[] attributeValues,
        final TSDataType[] typesToBind) {
      if (createOrUpdateDeviceIdList == null) {
        createOrUpdateDeviceIdList = new ArrayList<>();
        createOrUpdateDeviceIndexList = new ArrayList<>();
        createOrUpdateAttributeValueList = new ArrayList<>();
        variantColumnTypesToBind = new ArrayList<>();
      }
      createOrUpdateDeviceIdList.add(deviceId);
      createOrUpdateDeviceIndexList.add(deviceIndex);
      createOrUpdateAttributeValueList.add(attributeValues);
      variantColumnTypesToBind.add(typesToBind);
    }
  }
}
