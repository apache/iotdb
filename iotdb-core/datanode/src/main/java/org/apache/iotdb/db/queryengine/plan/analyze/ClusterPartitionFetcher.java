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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.partition.SchemaNodeManagementPartition;
import org.apache.iotdb.commons.partition.SchemaPartition;
import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.confignode.rpc.thrift.TDataPartitionReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataPartitionTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaNodeManagementReq;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaNodeManagementResp;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaPartitionReq;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaPartitionTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TTimeSlotList;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.sql.StatementAnalyzeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.partition.PartitionCache;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryReader;
import org.apache.iotdb.mpp.rpc.thrift.TRegionRouteReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.tsfile.file.metadata.IDeviceID;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.schema.table.Audit.TREE_MODEL_AUDIT_DATABASE;

public class ClusterPartitionFetcher implements IPartitionFetcher {

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  private final SeriesPartitionExecutor partitionExecutor;

  private final PartitionCache partitionCache;

  private final IClientManager<ConfigRegionId, ConfigNodeClient> configNodeClientManager =
      ConfigNodeClientManager.getInstance();

  private static final class ClusterPartitionFetcherHolder {

    private static final ClusterPartitionFetcher INSTANCE = new ClusterPartitionFetcher();

    private ClusterPartitionFetcherHolder() {}
  }

  public static ClusterPartitionFetcher getInstance() {
    return ClusterPartitionFetcherHolder.INSTANCE;
  }

  private ClusterPartitionFetcher() {
    this.partitionExecutor =
        SeriesPartitionExecutor.getSeriesPartitionExecutor(
            config.getSeriesPartitionExecutorClass(), config.getSeriesPartitionSlotNum());
    this.partitionCache = new PartitionCache();
  }

  @Override
  public SchemaPartition getSchemaPartition(
      final PathPatternTree patternTree, String userName, boolean needAuditDB) {
    patternTree.constructTree();
    final List<IDeviceID> deviceIDs = patternTree.getAllDevicePatterns();
    final Map<String, List<IDeviceID>> databaseToDeviceMap =
        partitionCache.getDatabaseToDevice(deviceIDs, true, false, userName);
    SchemaPartition schemaPartition;
    while (true) {
      schemaPartition = partitionCache.getSchemaPartition(databaseToDeviceMap);
      if (schemaPartition != null) {
        break;
      }
      final long schemaPartitionCacheGeneration =
          partitionCache.getSchemaPartitionCacheGeneration();
      try (final ConfigNodeClient client =
          configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        final TSchemaPartitionTableResp schemaPartitionTableResp =
            client.getSchemaPartitionTable(constructSchemaPartitionReq(patternTree));
        if (schemaPartitionTableResp.getStatus().getCode()
            == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          schemaPartition =
              parseSchemaPartitionTableRespIfCurrent(
                  schemaPartitionTableResp, schemaPartitionCacheGeneration);
          if (schemaPartition != null
              && !partitionCache.updateSchemaPartitionCache(
                  schemaPartitionTableResp.getSchemaPartitionTable(),
                  schemaPartitionCacheGeneration)) {
            schemaPartition = null;
          }
        } else {
          throw new IoTDBRuntimeException(
              schemaPartitionTableResp.getStatus().getMessage(),
              schemaPartitionTableResp.getStatus().getCode());
        }
      } catch (final ClientManagerException | TException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETSCHEMAPARTITION_S_A0156043,
                e.getMessage()));
      }
      if (schemaPartition != null) {
        break;
      }
    }
    if (!needAuditDB) {
      schemaPartition.removeDB(TREE_MODEL_AUDIT_DATABASE);
    }
    return schemaPartition;
  }

  @Override
  public SchemaPartition getSchemaPartition(final PathPatternTree patternTree) {
    return getSchemaPartition(patternTree, true);
  }

  @Override
  public SchemaPartition getSchemaPartition(PathPatternTree patternTree, boolean needAuditDB) {
    return getSchemaPartition(patternTree, null, needAuditDB);
  }

  @Override
  public SchemaPartition getOrCreateSchemaPartition(
      final PathPatternTree patternTree, final String userName) {
    return getOrCreateSchemaPartition(patternTree, userName, null);
  }

  @Override
  public SchemaPartition getOrCreateSchemaPartition(
      final PathPatternTree patternTree, final String userName, final MPPQueryContext context) {
    patternTree.constructTree();
    final List<IDeviceID> deviceIDs = patternTree.getAllDevicePatterns();
    SchemaPartition schemaPartition;
    while (true) {
      final Map<String, List<IDeviceID>> databaseToDeviceMap =
          partitionCache.getDatabaseToDevice(deviceIDs, true, true, userName);
      schemaPartition = partitionCache.getSchemaPartition(databaseToDeviceMap);
      if (schemaPartition != null) {
        break;
      }
      final long schemaPartitionCacheGeneration =
          partitionCache.getSchemaPartitionCacheGeneration();
      final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
      final boolean treeLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
      final boolean tableLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
      try {
        try (final ConfigNodeClient client =
            configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
          final TSchemaPartitionTableResp schemaPartitionTableResp =
              client.getOrCreateSchemaPartitionTable(constructSchemaPartitionReq(patternTree));
          if (schemaPartitionTableResp.getStatus().getCode()
              == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            schemaPartition =
                parseSchemaPartitionTableRespIfCurrent(
                    schemaPartitionTableResp, schemaPartitionCacheGeneration);
            if (schemaPartition != null
                && !partitionCache.updateSchemaPartitionCache(
                    schemaPartitionTableResp.getSchemaPartitionTable(),
                    schemaPartitionCacheGeneration)) {
              schemaPartition = null;
            }
          } else {
            throw new IoTDBRuntimeException(
                schemaPartitionTableResp.getStatus().getMessage(),
                schemaPartitionTableResp.getStatus().getCode());
          }
        }
      } catch (final ClientManagerException | TException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETORCREATESCHEMAPARTITION_4D22BE9B,
                e.getMessage()));
      } finally {
        if (treeLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
        }
        if (tableLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
        }
      }
      if (schemaPartition != null) {
        break;
      }
    }
    return schemaPartition;
  }

  @Override
  public SchemaNodeManagementPartition getSchemaNodeManagementPartitionWithLevel(
      final PathPatternTree patternTree,
      final PathPatternTree scope,
      final Integer level,
      final boolean canSeeAuditDB) {
    try (ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      patternTree.constructTree();
      final TSchemaNodeManagementResp schemaNodeManagementResp =
          client.getSchemaNodeManagementPartition(
              constructSchemaNodeManagementPartitionReq(patternTree, scope, level, canSeeAuditDB));

      return parseSchemaNodeManagementPartitionResp(schemaNodeManagementResp);
    } catch (final ClientManagerException | TException e) {
      throw new StatementAnalyzeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETSCHEMANODEMANAGEMENTPARTITION_84AC8509,
              e.getMessage()));
    }
  }

  @Override
  public DataPartition getDataPartition(
      final Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap) {
    DataPartition dataPartition = partitionCache.getDataPartition(databaseNameToQueryParamsMap);
    if (null == dataPartition) {
      dataPartition =
          fetchDataPartition(constructDataPartitionReqForQuery(databaseNameToQueryParamsMap), true);
    }
    return dataPartition;
  }

  @Override
  public DataPartition getDataPartition(
      final String database,
      final DeviceEntryDataSet dataSet,
      final List<TTimePartitionSlot> timePartitionSlots) {
    final Set<TSeriesPartitionSlot> seriesPartitionSlots = collectSeriesPartitionSlots(dataSet);
    DataPartition dataPartition =
        partitionCache.getDataPartition(database, seriesPartitionSlots, timePartitionSlots);
    if (null == dataPartition) {
      dataPartition =
          fetchDataPartition(
              constructDataPartitionReqForQuery(
                  database, seriesPartitionSlots, timePartitionSlots, false, false),
              true);
    }
    return dataPartition;
  }

  @Override
  public DataPartition getDataPartitionWithUnclosedTimeRange(
      final Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap) {
    // In this method, we must fetch from config node because it contains -oo or +oo
    // and there is no need to update cache because since we will never fetch it from cache, the
    // update operation will be only time waste
    return fetchDataPartition(
        constructDataPartitionReqForQuery(databaseNameToQueryParamsMap), false);
  }

  @Override
  public DataPartition getDataPartitionWithUnclosedTimeRange(
      final String database,
      final DeviceEntryDataSet dataSet,
      final List<TTimePartitionSlot> timePartitionSlots,
      final boolean needLeftAll,
      final boolean needRightAll) {
    final Set<TSeriesPartitionSlot> seriesPartitionSlots = collectSeriesPartitionSlots(dataSet);
    return fetchDataPartition(
        constructDataPartitionReqForQuery(
            database, seriesPartitionSlots, timePartitionSlots, needLeftAll, needRightAll),
        false);
  }

  private DataPartition fetchDataPartition(
      final TDataPartitionReq request, final boolean updateCache) {
    final long cacheGeneration =
        updateCache ? partitionCache.getDataPartitionCacheGeneration() : -1;
    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TDataPartitionTableResp dataPartitionTableResp = client.getDataPartitionTable(request);
      if (dataPartitionTableResp.getStatus().getCode()
          == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        final DataPartition dataPartition = parseDataPartitionResp(dataPartitionTableResp);
        if (updateCache) {
          partitionCache.updateDataPartitionCache(
              dataPartitionTableResp.getDataPartitionTable(), cacheGeneration);
        }
        return dataPartition;
      }
      throw new StatementAnalyzeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETDATAPARTITION_S_D21A0011,
              dataPartitionTableResp.getStatus().getMessage()));
    } catch (final ClientManagerException | TException e) {
      throw new StatementAnalyzeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETDATAPARTITION_S_D21A0011,
              e.getMessage()));
    }
  }

  @Override
  public DataPartition getOrCreateDataPartition(
      final Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap) {
    final long cacheGeneration = partitionCache.getDataPartitionCacheGeneration();
    DataPartition dataPartition = partitionCache.getDataPartition(databaseNameToQueryParamsMap);
    if (null == dataPartition) {
      // Do not use data partition cache
      try (final ConfigNodeClient client =
          configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        final TDataPartitionTableResp dataPartitionTableResp =
            client.getOrCreateDataPartitionTable(
                constructDataPartitionReq(databaseNameToQueryParamsMap));
        if (dataPartitionTableResp.getStatus().getCode()
            == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          dataPartition = parseDataPartitionResp(dataPartitionTableResp);
          partitionCache.updateDataPartitionCache(
              dataPartitionTableResp.getDataPartitionTable(), cacheGeneration);
        } else {
          throw new StatementAnalyzeException(
              String.format(
                  DataNodeQueryMessages
                      .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETORCREATEDATAPARTITION_2EB2EBBE,
                  dataPartitionTableResp.getStatus().getMessage()));
        }
      } catch (final ClientManagerException | TException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETORCREATEDATAPARTITION_2EB2EBBE,
                e.getMessage()));
      }
    }
    return dataPartition;
  }

  public DataPartition getDataPartitionForTestInsert(
      final List<DataPartitionQueryParam> params, final String userName) {
    final Map<String, List<DataPartitionQueryParam>> byDatabase =
        splitDataPartitionQueryParam(params, false, userName);
    if (byDatabase.values().stream().mapToInt(List::size).sum() != params.size()) {
      throw new SemanticException(
          DataNodeQueryMessages
              .EXCEPTION_TEST_INSERTION_REQUIRES_AN_EXISTING_DATABASE_FOR_EVERY_DEVICE_22548137);
    }
    final DataPartition partition = getDataPartition(byDatabase);
    for (Map.Entry<String, List<DataPartitionQueryParam>> entry : byDatabase.entrySet()) {
      for (DataPartitionQueryParam param : entry.getValue()) {
        final Map<TTimePartitionSlot, List<TRegionReplicaSet>> slots =
            partition
                .getDataPartitionMap()
                .getOrDefault(entry.getKey(), Collections.emptyMap())
                .getOrDefault(
                    partition.calculateDeviceGroupId(param.getDeviceID()), Collections.emptyMap());
        for (TTimePartitionSlot slot : param.getTimePartitionSlotList()) {
          if (!slots.containsKey(slot) || slots.get(slot).isEmpty()) {
            throw new SemanticException(
                String.format(
                    DataNodeQueryMessages
                        .EXCEPTION_TEST_INSERTION_REQUIRES_AN_EXISTING_DATA_PARTITION_FOR_ARG_AT_ARG_A5AABFF2,
                    param.getDeviceID(),
                    slot.getStartTime()));
          }
        }
      }
    }
    return partition;
  }

  @Override
  public DataPartition getOrCreateDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
    final long cacheGeneration = partitionCache.getDataPartitionCacheGeneration();
    final Map<String, List<DataPartitionQueryParam>> splitDataPartitionQueryParams =
        splitDataPartitionQueryParam(
            dataPartitionQueryParams, config.isAutoCreateSchemaEnabled(), userName);
    DataPartition dataPartition = partitionCache.getDataPartition(splitDataPartitionQueryParams);
    if (null != dataPartition) {
      return dataPartition;
    }

    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TDataPartitionReq req = constructDataPartitionReq(splitDataPartitionQueryParams);
      final TDataPartitionTableResp dataPartitionTableResp =
          client.getOrCreateDataPartitionTable(req);

      if (dataPartitionTableResp.getStatus().getCode()
          == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        dataPartition = parseDataPartitionResp(dataPartitionTableResp);
        partitionCache.updateDataPartitionCache(
            dataPartitionTableResp.getDataPartitionTable(), cacheGeneration);
      } else {
        throw new IoTDBRuntimeException(
            dataPartitionTableResp.getStatus().getMessage(),
            dataPartitionTableResp.getStatus().getCode());
      }
    } catch (final ClientManagerException | TException e) {
      throw new StatementAnalyzeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETORCREATEDATAPARTITION_2EB2EBBE,
              e.getMessage()),
          e);
    }
    return dataPartition;
  }

  @Override
  public DataPartition getOrCreateDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams,
      final String userName,
      final MPPQueryContext context) {
    while (true) {
      final long cacheGeneration = partitionCache.getDataPartitionCacheGeneration();
      final DataPartition dataPartition =
          withValidationReadLocksReleasedAndCheckForSchemaChanges(
              context, () -> getOrCreateDataPartition(dataPartitionQueryParams, userName));
      if (cacheGeneration == partitionCache.getDataPartitionCacheGeneration()) {
        return dataPartition;
      }
    }
  }

  static <T> T withValidationReadLocksReleased(
      final MPPQueryContext context, final Supplier<T> action) {
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    final boolean treeLockReleased =
        schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    final boolean tableLockReleased =
        schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    try {
      return action.get();
    } finally {
      if (treeLockReleased) {
        schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
      }
      if (tableLockReleased) {
        schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
      }
    }
  }

  static <T> T withValidationReadLocksReleasedAndCheckForSchemaChanges(
      final MPPQueryContext context, final Supplier<T> action) {
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    final long treeWriteLockGeneration =
        getWriteLockGenerationIfHeld(
            context, SchemaLockType.VALIDATE_VS_DELETION_TREE, schemaLockManager);
    final long tableWriteLockGeneration =
        getWriteLockGenerationIfHeld(
            context, SchemaLockType.VALIDATE_VS_DELETION_TABLE, schemaLockManager);

    final T result = withValidationReadLocksReleased(context, action);

    if ((treeWriteLockGeneration >= 0
            && treeWriteLockGeneration
                != schemaLockManager.getWriteLockGeneration(
                    SchemaLockType.VALIDATE_VS_DELETION_TREE))
        || (tableWriteLockGeneration >= 0
            && tableWriteLockGeneration
                != schemaLockManager.getWriteLockGeneration(
                    SchemaLockType.VALIDATE_VS_DELETION_TABLE))) {
      throw new IoTDBRuntimeException(
          DataNodeQueryMessages
              .EXCEPTION_SCHEMA_CHANGED_WHILE_LOAD_WAS_RESOLVING_DATA_PARTITIONS_RETRY_THE_LOAD_STATEMENT_66108275,
          TSStatusCode.LOAD_FILE_ERROR.getStatusCode());
    }
    return result;
  }

  private static long getWriteLockGenerationIfHeld(
      final MPPQueryContext context,
      final SchemaLockType lockType,
      final DataNodeSchemaLockManager schemaLockManager) {
    return context != null && context.getAcquiredLocks().contains(lockType)
        ? schemaLockManager.getWriteLockGeneration(lockType)
        : -1;
  }

  @Override
  public DataPartition getCachedDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
    final List<IDeviceID> deviceIDsWithoutDatabase =
        dataPartitionQueryParams.stream()
            .filter(param -> param.getDatabaseName() == null)
            .map(DataPartitionQueryParam::getDeviceID)
            .collect(Collectors.toList());
    final Map<IDeviceID, String> deviceToDatabase =
        deviceIDsWithoutDatabase.isEmpty()
            ? Collections.emptyMap()
            : partitionCache.getDeviceToDatabase(deviceIDsWithoutDatabase, false, false, userName);
    final Map<String, List<DataPartitionQueryParam>> databaseToQueryParams = new HashMap<>();
    for (final DataPartitionQueryParam param : dataPartitionQueryParams) {
      final String database =
          param.getDatabaseName() == null
              ? deviceToDatabase.get(param.getDeviceID())
              : param.getDatabaseName();
      if (database == null) {
        return null;
      }
      databaseToQueryParams.computeIfAbsent(database, key -> new ArrayList<>()).add(param);
    }
    return partitionCache.getCachedDataPartition(databaseToQueryParams);
  }

  @Override
  public long getDataPartitionCacheGeneration() {
    return partitionCache.getDataPartitionCacheGeneration();
  }

  @Override
  public boolean updateRegionCache(final TRegionRouteReq req) {
    return partitionCache.updateGroupIdToReplicaSetMap(req.getTimestamp(), req.getRegionRouteMap());
  }

  public List<TRegionReplicaSet> getRegionReplicaSet(List<TConsensusGroupId> consensusGroupIds) {
    return partitionCache.getRegionReplicaSet(consensusGroupIds);
  }

  @Override
  public void invalidAllCache() {
    partitionCache.invalidAllCache();
  }

  public void invalidReplicaSetCache(final TConsensusGroupId regionId) {
    partitionCache.invalidReplicaSetCache(regionId);
  }

  @Override
  public SchemaPartition getOrCreateSchemaPartition(
      final String database, final List<IDeviceID> deviceIDs, final String userName) {
    return getOrCreateSchemaPartition(database, deviceIDs, true, userName, null);
  }

  @Override
  public SchemaPartition getOrCreateSchemaPartition(
      final String database,
      final List<IDeviceID> deviceIDs,
      final String userName,
      final MPPQueryContext context) {
    return getOrCreateSchemaPartition(database, deviceIDs, true, userName, context);
  }

  // deviceIDs is null if search the whole database, in which case we skip the cache and fetch the
  // configNode directly
  @Override
  public SchemaPartition getSchemaPartition(
      final String database, final @Nullable List<IDeviceID> deviceIDs) {
    return getOrCreateSchemaPartition(database, deviceIDs, false, null, null);
  }

  public boolean needLastCache(final String database) {
    return partitionCache.isNeedLastCache(database);
  }

  private SchemaPartition getOrCreateSchemaPartition(
      final String database,
      final @Nullable List<IDeviceID> deviceIDs,
      final boolean isAutoCreate,
      final String userName,
      final MPPQueryContext context) {
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    partitionCache.checkAndAutoCreateDatabase(database, isAutoCreate, userName, context);

    SchemaPartition schemaPartition;
    while (true) {
      schemaPartition =
          Objects.nonNull(deviceIDs)
              ? partitionCache.getSchemaPartition(Collections.singletonMap(database, deviceIDs))
              : null;
      if (schemaPartition != null) {
        break;
      }
      final long schemaPartitionCacheGeneration =
          partitionCache.getSchemaPartitionCacheGeneration();
      final boolean treeLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
      final boolean tableLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
      try {
        try (final ConfigNodeClient client =
            configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
          final List<TSeriesPartitionSlot> partitionSlots =
              Objects.nonNull(deviceIDs)
                  ? deviceIDs.stream()
                      .map(partitionExecutor::getSeriesPartitionSlot)
                      .distinct()
                      .collect(Collectors.toList())
                  : Collections.emptyList();
          final TSchemaPartitionTableResp schemaPartitionTableResp =
              isAutoCreate
                  ? client.getOrCreateSchemaPartitionTableWithSlots(
                      Collections.singletonMap(database, partitionSlots))
                  : client.getSchemaPartitionTableWithSlots(
                      Collections.singletonMap(database, partitionSlots));
          if (schemaPartitionTableResp.getStatus().getCode()
              == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            schemaPartition =
                parseSchemaPartitionTableRespIfCurrent(
                    schemaPartitionTableResp, schemaPartitionCacheGeneration);
            if (schemaPartition != null
                && !partitionCache.updateSchemaPartitionCache(
                    schemaPartitionTableResp.getSchemaPartitionTable(),
                    schemaPartitionCacheGeneration)) {
              schemaPartition = null;
            }
          } else {
            throw new IoTDBRuntimeException(
                schemaPartitionTableResp.getStatus().getMessage(),
                schemaPartitionTableResp.getStatus().getCode());
          }
        }
      } catch (final ClientManagerException | TException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETSCHEMAPARTITION_S_A0156043,
                e.getMessage()));
      } finally {
        if (treeLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
        }
        if (tableLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
        }
      }
      if (schemaPartition != null) {
        break;
      }
    }
    return schemaPartition;
  }

  @Nullable
  private SchemaPartition parseSchemaPartitionTableRespIfCurrent(
      final TSchemaPartitionTableResp schemaPartitionTableResp, final long expectedGeneration) {
    if (partitionCache.getSchemaPartitionCacheGeneration() != expectedGeneration) {
      return null;
    }
    try {
      return parseSchemaPartitionTableResp(schemaPartitionTableResp);
    } catch (final RuntimeException e) {
      if (partitionCache.getSchemaPartitionCacheGeneration() != expectedGeneration) {
        return null;
      }
      throw e;
    }
  }

  /** split data partition query param by database */
  private Map<String, List<DataPartitionQueryParam>> splitDataPartitionQueryParam(
      final List<DataPartitionQueryParam> dataPartitionQueryParams,
      final boolean isAutoCreate,
      final String userName) {
    final List<IDeviceID> deviceIDs = new ArrayList<>();
    for (final DataPartitionQueryParam dataPartitionQueryParam : dataPartitionQueryParams) {
      deviceIDs.add(dataPartitionQueryParam.getDeviceID());
    }
    Map<IDeviceID, String> deviceToDatabase = null;
    final Map<String, List<DataPartitionQueryParam>> result = new HashMap<>();
    for (final DataPartitionQueryParam dataPartitionQueryParam : dataPartitionQueryParams) {
      final IDeviceID deviceID = dataPartitionQueryParam.getDeviceID();
      String database = null;
      if (dataPartitionQueryParam.getDatabaseName() == null) {
        if (deviceToDatabase == null) {
          deviceToDatabase =
              partitionCache.getDeviceToDatabase(deviceIDs, true, isAutoCreate, userName);
        }
        if (deviceToDatabase.containsKey(deviceID)) {
          database = deviceToDatabase.get(deviceID);
        }
      } else {
        database = dataPartitionQueryParam.getDatabaseName();
      }
      if (database != null) {
        result.computeIfAbsent(database, key -> new ArrayList<>()).add(dataPartitionQueryParam);
      }
    }
    return result;
  }

  private TSchemaPartitionReq constructSchemaPartitionReq(final PathPatternTree patternTree) {
    try {
      return new TSchemaPartitionReq(patternTree.serialize());
    } catch (final IOException e) {
      throw new StatementAnalyzeException(
          DataNodeQueryMessages.AN_ERROR_OCCURRED_WHEN_SERIALIZING_PATTERN_TREE);
    }
  }

  private TSchemaNodeManagementReq constructSchemaNodeManagementPartitionReq(
      final PathPatternTree patternTree,
      final PathPatternTree scope,
      final Integer level,
      boolean needAuditDB) {
    try {
      final TSchemaNodeManagementReq schemaNodeManagementReq =
          new TSchemaNodeManagementReq(patternTree.serialize());
      schemaNodeManagementReq.setScopePatternTree(scope.serialize());
      schemaNodeManagementReq.setNeedAuditDB(needAuditDB);
      if (null == level) {
        schemaNodeManagementReq.setLevel(-1);
      } else {
        schemaNodeManagementReq.setLevel(level);
      }
      return schemaNodeManagementReq;
    } catch (final IOException e) {
      throw new StatementAnalyzeException(
          DataNodeQueryMessages.AN_ERROR_OCCURRED_WHEN_SERIALIZING_PATTERN_TREE);
    }
  }

  private static class ComplexTimeSlotList {

    Set<TTimePartitionSlot> timeSlotList;
    boolean needLeftAll;
    boolean needRightAll;

    private ComplexTimeSlotList(final boolean needLeftAll, final boolean needRightAll) {
      timeSlotList = new HashSet<>();
      this.needLeftAll = needLeftAll;
      this.needRightAll = needRightAll;
    }

    private void putTimeSlot(final List<TTimePartitionSlot> slotList) {
      timeSlotList.addAll(slotList);
    }
  }

  private TDataPartitionReq constructDataPartitionReq(
      final Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap) {
    final Map<String, Map<TSeriesPartitionSlot, TTimeSlotList>> partitionSlotsMap = new HashMap<>();
    for (final Map.Entry<String, List<DataPartitionQueryParam>> entry :
        databaseNameToQueryParamsMap.entrySet()) {
      // for each sg
      final Map<TSeriesPartitionSlot, TTimeSlotList> deviceToTimePartitionMap = new HashMap<>();

      final Map<TSeriesPartitionSlot, ComplexTimeSlotList> seriesSlotTimePartitionMap =
          new HashMap<>();

      for (final DataPartitionQueryParam queryParam : entry.getValue()) {
        seriesSlotTimePartitionMap
            .computeIfAbsent(
                partitionExecutor.getSeriesPartitionSlot(queryParam.getDeviceID()),
                k ->
                    new ComplexTimeSlotList(
                        queryParam.isNeedLeftAll(), queryParam.isNeedRightAll()))
            .putTimeSlot(queryParam.getTimePartitionSlotList());
      }
      seriesSlotTimePartitionMap.forEach(
          (k, v) ->
              deviceToTimePartitionMap.put(
                  k,
                  new TTimeSlotList(
                      new ArrayList<>(v.timeSlotList), v.needLeftAll, v.needRightAll)));
      partitionSlotsMap.put(entry.getKey(), deviceToTimePartitionMap);
    }
    return new TDataPartitionReq(partitionSlotsMap);
  }

  /** For query, DataPartitionQueryParam is shared by each device */
  private TDataPartitionReq constructDataPartitionReqForQuery(
      final Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap) {
    final Map<String, Map<TSeriesPartitionSlot, TTimeSlotList>> partitionSlotsMap = new HashMap<>();
    TTimeSlotList sharedTTimeSlotList = null;
    for (final Map.Entry<String, List<DataPartitionQueryParam>> entry :
        databaseNameToQueryParamsMap.entrySet()) {
      // for each sg
      final Map<TSeriesPartitionSlot, TTimeSlotList> deviceToTimePartitionMap = new HashMap<>();

      for (final DataPartitionQueryParam queryParam : entry.getValue()) {
        if (sharedTTimeSlotList == null) {
          sharedTTimeSlotList =
              new TTimeSlotList(
                  queryParam.getTimePartitionSlotList(),
                  queryParam.isNeedLeftAll(),
                  queryParam.isNeedRightAll());
        }
        deviceToTimePartitionMap.putIfAbsent(
            partitionExecutor.getSeriesPartitionSlot(queryParam.getDeviceID()),
            sharedTTimeSlotList);
      }
      partitionSlotsMap.put(entry.getKey(), deviceToTimePartitionMap);
    }
    return new TDataPartitionReq(partitionSlotsMap);
  }

  private TDataPartitionReq constructDataPartitionReqForQuery(
      final String database,
      final Set<TSeriesPartitionSlot> seriesPartitionSlots,
      final List<TTimePartitionSlot> timePartitionSlots,
      final boolean needLeftAll,
      final boolean needRightAll) {
    final TTimeSlotList sharedTimeSlotList =
        new TTimeSlotList(timePartitionSlots, needLeftAll, needRightAll);
    final Map<TSeriesPartitionSlot, TTimeSlotList> seriesSlotToTimeSlots = new HashMap<>();
    for (final TSeriesPartitionSlot seriesPartitionSlot : seriesPartitionSlots) {
      seriesSlotToTimeSlots.put(seriesPartitionSlot, sharedTimeSlotList);
    }
    return new TDataPartitionReq(Collections.singletonMap(database, seriesSlotToTimeSlots));
  }

  private Set<TSeriesPartitionSlot> collectSeriesPartitionSlots(final DeviceEntryDataSet dataSet) {
    if (!dataSet.getSeriesPartitionSlots().isEmpty()) {
      return dataSet.getSeriesPartitionSlots();
    }
    final Set<TSeriesPartitionSlot> seriesPartitionSlots = new HashSet<>();
    try (final DeviceEntryReader reader = dataSet.openReader()) {
      while (reader.hasNext()) {
        seriesPartitionSlots.add(
            partitionExecutor.getSeriesPartitionSlot(reader.next().getDeviceID()));
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return seriesPartitionSlots;
  }

  private SchemaPartition parseSchemaPartitionTableResp(
      final TSchemaPartitionTableResp schemaPartitionTableResp) {
    final Map<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> regionReplicaMap =
        new HashMap<>();
    for (final Map.Entry<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> entry1 :
        schemaPartitionTableResp.getSchemaPartitionTable().entrySet()) {
      String database = entry1.getKey();
      final Map<TSeriesPartitionSlot, TRegionReplicaSet> result1 =
          regionReplicaMap.computeIfAbsent(database, k -> new HashMap<>());
      Map<TSeriesPartitionSlot, TConsensusGroupId> seriesPartitionTable = entry1.getValue();

      if (seriesPartitionTable.size() == 1) {
        // Fast collection in case of query for single device
        Map.Entry<TSeriesPartitionSlot, TConsensusGroupId> seriesPartitionEntry =
            seriesPartitionTable.entrySet().iterator().next();
        List<TRegionReplicaSet> regionReplicaSets =
            partitionCache.getRegionReplicaSet(
                Collections.singletonList(seriesPartitionEntry.getValue()));
        result1.put(seriesPartitionEntry.getKey(), regionReplicaSets.get(0));
        continue;
      }

      List<TConsensusGroupId> distinctRegionGroupIds =
          new ArrayList<>(new HashSet<>(seriesPartitionTable.values()));
      List<TRegionReplicaSet> regionReplicaSets =
          partitionCache.getRegionReplicaSet(distinctRegionGroupIds);
      Map<TConsensusGroupId, TRegionReplicaSet> groupIdToReplicaSet = new HashMap<>();
      for (int index = 0; index < distinctRegionGroupIds.size(); index++) {
        groupIdToReplicaSet.put(distinctRegionGroupIds.get(index), regionReplicaSets.get(index));
      }

      for (Map.Entry<TSeriesPartitionSlot, TConsensusGroupId> entry2 :
          seriesPartitionTable.entrySet()) {
        result1.put(entry2.getKey(), groupIdToReplicaSet.get(entry2.getValue()));
      }
    }
    return new SchemaPartition(
        regionReplicaMap,
        IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionExecutorClass(),
        IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionSlotNum());
  }

  private SchemaNodeManagementPartition parseSchemaNodeManagementPartitionResp(
      final TSchemaNodeManagementResp schemaNodeManagementResp) {
    return new SchemaNodeManagementPartition(
        schemaNodeManagementResp.getSchemaRegionMap(),
        IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionExecutorClass(),
        IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionSlotNum(),
        schemaNodeManagementResp.getMatchedNode());
  }

  private DataPartition parseDataPartitionResp(
      final TDataPartitionTableResp dataPartitionTableResp) {
    final Set<TConsensusGroupId> uniqueConsensusGroupIds = new HashSet<>();
    for (final Map<
            String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        partitionTable : Collections.singleton(dataPartitionTableResp.getDataPartitionTable())) {
      for (final Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>
          seriesPartitionMap : partitionTable.values()) {
        for (final Map<TTimePartitionSlot, List<TConsensusGroupId>> timePartitionMap :
            seriesPartitionMap.values()) {
          for (final List<TConsensusGroupId> consensusGroupIds : timePartitionMap.values()) {
            uniqueConsensusGroupIds.addAll(consensusGroupIds);
          }
        }
      }
    }

    final List<TRegionReplicaSet> allRegionReplicaSets =
        partitionCache.getRegionReplicaSet(new ArrayList<>(uniqueConsensusGroupIds));
    final List<TConsensusGroupId> consensusGroupIds = new ArrayList<>(uniqueConsensusGroupIds);
    final Map<TConsensusGroupId, TRegionReplicaSet> regionReplicaSetMap = new HashMap<>();
    for (int i = 0; i < allRegionReplicaSets.size(); i++) {
      regionReplicaSetMap.put(consensusGroupIds.get(i), allRegionReplicaSets.get(i));
    }

    final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
        regionReplicaSet = new HashMap<>();
    for (final Map.Entry<
            String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        entry1 : dataPartitionTableResp.getDataPartitionTable().entrySet()) {
      final Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> result1 =
          regionReplicaSet.computeIfAbsent(entry1.getKey(), k -> new HashMap<>());
      for (final Map.Entry<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>
          entry2 : entry1.getValue().entrySet()) {
        final Map<TTimePartitionSlot, List<TRegionReplicaSet>> result2 =
            result1.computeIfAbsent(entry2.getKey(), k -> new HashMap<>());
        for (final Map.Entry<TTimePartitionSlot, List<TConsensusGroupId>> entry3 :
            entry2.getValue().entrySet()) {
          final List<TRegionReplicaSet> regionReplicaSets = new ArrayList<>();
          for (TConsensusGroupId groupId : entry3.getValue()) {
            regionReplicaSets.add(regionReplicaSetMap.get(groupId));
          }
          result2.put(entry3.getKey(), regionReplicaSets);
        }
      }
    }

    return new DataPartition(
        regionReplicaSet,
        config.getSeriesPartitionExecutorClass(),
        config.getSeriesPartitionSlotNum());
  }
}
