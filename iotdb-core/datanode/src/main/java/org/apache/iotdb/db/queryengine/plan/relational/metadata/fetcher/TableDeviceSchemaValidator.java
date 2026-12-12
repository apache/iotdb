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
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Constants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;

public class TableDeviceSchemaValidator {
  private static final Object[] EMPTY_ATTRIBUTE_VALUE_LIST = new Object[0];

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
    final boolean tableHasAttributeColumns =
        cache.hasAttributeColumns(schemaValidation.getDatabase(), schemaValidation.getTableName());
    // TEST INSERT must fetch cold devices so it can validate existence without creating schema.
    final boolean skipDeviceSchemaFetch =
        attributeKeyList.isEmpty()
            && !tableHasAttributeColumns
            && (context == null || !context.isTestInsert());
    // In normal inserts, null attributes mean no-op. Raw null is reserved for explicit clears.
    final List<Object[]> attributeValueList =
        skipDeviceSchemaFetch
            ? Collections.nCopies(deviceIdList.size(), EMPTY_ATTRIBUTE_VALUE_LIST)
            : normalizeNullAttributeValuesForInsert(schemaValidation.getAttributeValueList());

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.VALIDATING_DEVICE_SCHEMA_ARG_ARG_AND_OTHER_ARG_DEVICES,
          schemaValidation.getTableName(),
          Arrays.toString(deviceIdList.get(0)),
          deviceIdList.size() - 1);
    }
    ValidateResult validateResult =
        validateDeviceSchemaInCache(
            schemaValidation,
            deviceIdList,
            attributeKeyList,
            attributeValueList,
            tableHasAttributeColumns);
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.DEVICES_ARE_MISSING, validateResult.missingDeviceIndexList.size());
    }

    if (!validateResult.missingDeviceIndexList.isEmpty() && !skipDeviceSchemaFetch) {
      validateResult =
          fetchAndValidateDeviceSchema(
              schemaValidation,
              validateResult,
              context,
              deviceIdList,
              attributeKeyList,
              attributeValueList);
    }

    if (!validateResult.missingDeviceIndexList.isEmpty()
        || !validateResult.attributeUpdateDeviceIndexList.isEmpty()) {
      autoCreateOrUpdateDeviceSchema(
          schemaValidation,
          validateResult,
          context,
          deviceIdList,
          attributeKeyList,
          attributeValueList);
    }

    if (skipDeviceSchemaFetch) {
      validateResult.missingDeviceIndexList.forEach(
          deviceIndex ->
              cache.putNoAttributeSchema(
                  schemaValidation.getDatabase(),
                  convertTagValuesToDeviceID(
                      schemaValidation.getTableName(), (String[]) deviceIdList.get(deviceIndex))));
    }
  }

  private ValidateResult validateDeviceSchemaInCache(
      final ITableDeviceSchemaValidation schemaValidation,
      final List<Object[]> deviceIdList,
      final List<String> attributeKeyList,
      final List<Object[]> attributeValueList,
      final boolean tableHasAttributeColumns) {
    final ValidateResult result = new ValidateResult();

    for (int i = 0, size = deviceIdList.size(); i < size; i++) {
      final Map<String, Binary> attributeMap =
          TableDeviceSchemaCache.getInstance()
              .getDeviceAttribute(
                  schemaValidation.getDatabase(),
                  convertTagValuesToDeviceID(
                      schemaValidation.getTableName(), (String[]) deviceIdList.get(i)),
                  tableHasAttributeColumns);
      if (attributeMap == null) {
        result.missingDeviceIndexList.add(i);
      } else {
        if (isAttributeUpdateRequired(attributeKeyList, attributeValueList.get(i), attributeMap)) {
          result.attributeUpdateDeviceIndexList.add(i);
        }
      }
    }
    return result;
  }

  private ValidateResult fetchAndValidateDeviceSchema(
      final ITableDeviceSchemaValidation schemaValidation,
      final ValidateResult previousValidateResult,
      final MPPQueryContext context,
      final List<Object[]> deviceIdList,
      final List<String> attributeKeyList,
      final List<Object[]> attributeValueList) {
    final Map<IDeviceID, Map<String, Binary>> fetchedDeviceSchema =
        fetcher.fetchMissingDeviceSchemaForDataInsertion(
            new FetchDevice(
                schemaValidation.getDatabase(),
                schemaValidation.getTableName(),
                previousValidateResult.missingDeviceIndexList.stream()
                    .map(deviceIdList::get)
                    .collect(Collectors.toList())),
            context);

    final ValidateResult result = new ValidateResult();
    for (final int index : previousValidateResult.missingDeviceIndexList) {
      final Map<String, Binary> attributeMap =
          fetchedDeviceSchema.get(
              convertTagValuesToDeviceID(
                  schemaValidation.getTableName(), (String[]) deviceIdList.get(index)));
      if (attributeMap == null) {
        result.missingDeviceIndexList.add(index);
      } else {
        constructAttributeUpdateDeviceIndexList(
            attributeKeyList, attributeValueList, result, index, attributeMap);
      }
    }

    result.attributeUpdateDeviceIndexList.addAll(
        previousValidateResult.attributeUpdateDeviceIndexList);

    return result;
  }

  private void constructAttributeUpdateDeviceIndexList(
      final List<String> attributeKeyList,
      final List<Object[]> attributeValueList,
      final ValidateResult result,
      final int index,
      final Map<String, Binary> attributeMap) {
    if (isAttributeUpdateRequired(attributeKeyList, attributeValueList.get(index), attributeMap)) {
      result.attributeUpdateDeviceIndexList.add(index);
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
      final ValidateResult previousValidateResult,
      final MPPQueryContext context,
      final List<Object[]> inputDeviceIdList,
      final List<String> attributeKeyList,
      final List<Object[]> intPutAttributeValueList) {
    if (context != null) {
      context.checkSchemaModificationAllowed();
    }
    final int size =
        previousValidateResult.missingDeviceIndexList.size()
            + previousValidateResult.attributeUpdateDeviceIndexList.size();
    final List<Object[]> deviceIdList = new ArrayList<>(size);
    final List<Object[]> attributeValueList = new ArrayList<>(size);

    previousValidateResult.missingDeviceIndexList.forEach(
        index -> {
          deviceIdList.add(inputDeviceIdList.get(index));
          attributeValueList.add(intPutAttributeValueList.get(index));
        });

    previousValidateResult.attributeUpdateDeviceIndexList.forEach(
        index -> {
          deviceIdList.add(inputDeviceIdList.get(index));
          attributeValueList.add(intPutAttributeValueList.get(index));
        });

    final ExecutionResult executionResult =
        coordinator.executeForTableModel(
            new CreateOrUpdateDevice(
                schemaValidation.getDatabase(),
                schemaValidation.getTableName(),
                deviceIdList,
                attributeKeyList,
                attributeValueList),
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
  }

  public static void checkObject4DeviceId(final Object[] deviceId) {
    throw new SemanticException(DataNodeQueryMessages.THE_OBJECT_TYPE_COLUMN_IS_NOT_SUPPORTED);
  }

  private static class ValidateResult {
    final List<Integer> missingDeviceIndexList = new ArrayList<>();
    final List<Integer> attributeUpdateDeviceIndexList = new ArrayList<>();
  }
}
