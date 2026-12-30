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

package org.apache.iotdb.db.queryengine.plan.analyze.cache.partition;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.external.caffeine.cache.Cache;
import org.apache.iotdb.commons.external.caffeine.cache.Caffeine;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.partition.DataPartitionTable;
import org.apache.iotdb.commons.partition.SchemaPartition;
import org.apache.iotdb.commons.partition.SchemaPartitionTable;
import org.apache.iotdb.commons.partition.SeriesPartitionTable;
import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.table.Audit;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetDatabaseReq;
import org.apache.iotdb.confignode.rpc.thrift.TRegionRouteMapResp;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.DataNodeMemoryConfig;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.sql.StatementAnalyzeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.schemaregion.utils.MetaUtils;
import org.apache.iotdb.db.service.metrics.CacheMetrics;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.annotations.TreeModel;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class PartitionCache {

  private static final Logger logger = LoggerFactory.getLogger(PartitionCache.class);
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final DataNodeMemoryConfig memoryConfig =
      IoTDBDescriptor.getInstance().getMemoryConfig();
  private static final List<String> ROOT_PATH = Arrays.asList("root", "**");

  private static boolean isNeedLastCacheEnabled(final TDatabaseSchema databaseSchema) {
    return !databaseSchema.isSetNeedLastCache() || databaseSchema.isNeedLastCache();
  }

  /** calculate slotId by device */
  private final String seriesSlotExecutorName = config.getSeriesPartitionExecutorClass();

  private final int seriesPartitionSlotNum = config.getSeriesPartitionSlotNum();
  private final SeriesPartitionExecutor partitionExecutor;

  /** the cache of database */
  private final Map<String, Boolean> database2NeedLastCacheCache = new HashMap<>();

  /** database -> schemaPartitionTable */
  private final Cache<String, SchemaPartitionTable> schemaPartitionCache;

  /** database -> dataPartitionTable */
  private final Cache<String, DataPartitionTable> dataPartitionCache;

  /** the latest time when groupIdToReplicaSetMap updated. */
  private final AtomicLong latestUpdateTime = new AtomicLong(0);

  /** Changes whenever data partition entries are invalidated. */
  private final AtomicLong dataPartitionCacheGeneration = new AtomicLong(0);

  /** Changes whenever schema partition entries are invalidated. */
  private final AtomicLong schemaPartitionCacheGeneration = new AtomicLong(0);

  /** TConsensusGroupId -> TRegionReplicaSet */
  private final Map<TConsensusGroupId, TRegionReplicaSet> groupIdToReplicaSetMap = new HashMap<>();

  /** The lock of cache */
  private final ReentrantReadWriteLock databaseCacheLock = new ReentrantReadWriteLock();

  private final ReentrantReadWriteLock schemaPartitionCacheLock = new ReentrantReadWriteLock();
  private final ReentrantReadWriteLock dataPartitionCacheLock = new ReentrantReadWriteLock();
  private final ReentrantReadWriteLock regionReplicaSetLock = new ReentrantReadWriteLock();

  private final IClientManager<ConfigRegionId, ConfigNodeClient> configNodeClientManager =
      ConfigNodeClientManager.getInstance();

  private final CacheMetrics cacheMetrics;
  private final IMemoryBlock memoryBlock;

  public PartitionCache() {
    this.memoryBlock =
        memoryConfig
            .getPartitionCacheMemoryManager()
            .exactAllocate(DataNodeMemoryConfig.PARTITION_CACHE, MemoryBlockType.STATIC);
    this.memoryBlock.allocate(this.memoryBlock.getTotalMemorySizeInBytes());
    // TODO @spricoder: PartitionCache need to be controlled according to memory
    this.schemaPartitionCache =
        Caffeine.newBuilder().maximumSize(config.getPartitionCacheSize()).build();
    this.dataPartitionCache =
        Caffeine.newBuilder().maximumSize(config.getPartitionCacheSize()).build();
    this.partitionExecutor =
        SeriesPartitionExecutor.getSeriesPartitionExecutor(
            this.seriesSlotExecutorName, this.seriesPartitionSlotNum);
    this.cacheMetrics = CacheMetrics.getInstance();
  }

  protected void failIfMetadataLeaseFenced() {
    MetadataLeaseManager.getInstance()
        .failIfMetadataLeaseFenced(LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
  }

  // region database cache

  /**
   * get database to device map
   *
   * <p>Tree model only: a tree model device path contains its database, while a table model device
   * (table + tags) can only be resolved with a known database.
   *
   * @param deviceIDs the devices that need to hit
   * @param tryToFetch whether try to get all database from config node
   * @param isAutoCreate whether auto create database when cache miss
   * @param userName the userName
   */
  @TreeModel
  public Map<String, List<IDeviceID>> getDatabaseToDevice(
      final List<IDeviceID> deviceIDs,
      final boolean tryToFetch,
      final boolean isAutoCreate,
      final String userName) {
    failIfMetadataLeaseFenced();
    final DatabaseCacheResult<String, List<IDeviceID>> result =
        new DatabaseCacheResult<String, List<IDeviceID>>() {
          @Override
          public void put(final IDeviceID device, final String databaseName) {
            map.computeIfAbsent(databaseName, k -> new ArrayList<>()).add(device);
          }
        };
    // Tree model only, see the javadoc above.
    getDatabaseCacheResult(result, deviceIDs, tryToFetch, isAutoCreate, userName, false);
    return result.getMap();
  }

  /**
   * get device to database map
   *
   * <p>Tree model only: a tree model device path contains its database, while a table model device
   * (table + tags) can only be resolved with a known database.
   *
   * @param deviceIDs the devices that need to hit
   * @param tryToFetch whether try to get all database from config node
   * @param isAutoCreate whether auto create database when cache miss
   * @param userName the userName
   */
  @TreeModel
  public Map<IDeviceID, String> getDeviceToDatabase(
      final List<IDeviceID> deviceIDs,
      final boolean tryToFetch,
      final boolean isAutoCreate,
      final String userName) {
    failIfMetadataLeaseFenced();
    final DatabaseCacheResult<IDeviceID, String> result =
        new DatabaseCacheResult<IDeviceID, String>() {
          @Override
          public void put(final IDeviceID device, final String databaseName) {
            map.put(device, databaseName);
          }
        };
    // Tree model only, see the javadoc above.
    getDatabaseCacheResult(result, deviceIDs, tryToFetch, isAutoCreate, userName, false);
    return result.getMap();
  }

  /**
   * get database of device
   *
   * @param deviceID the path of device
   * @return database name, return {@code null} if cache miss
   */
  private String getDatabaseName(final IDeviceID deviceID) {
    for (final String database : database2NeedLastCacheCache.keySet()) {
      if (PathUtils.isStartWith(deviceID, database)) {
        return database;
      }
    }
    return null;
  }

  /**
   * judge whether this database is existed
   *
   * @param database name
   * @return {@code true} if this database exists
   */
  private boolean containsDatabase(final String database) {
    databaseCacheLock.readLock().lock();
    try {
      return database2NeedLastCacheCache.containsKey(database);
    } finally {
      databaseCacheLock.readLock().unlock();
    }
  }

  /**
   * get all database from configNode and update database cache
   *
   * <p>Tree model only: the databases requested from the config node are the tree model ones.
   *
   * @param result the result of get database cache
   * @param deviceIDs the devices that need to hit
   */
  @TreeModel
  private void fetchDatabaseAndUpdateCache(
      final DatabaseCacheResult<?, ?> result, final List<IDeviceID> deviceIDs)
      throws ClientManagerException, TException {
    databaseCacheLock.writeLock().lock();
    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      result.reset();
      getDatabaseMap(result, deviceIDs, true);
      if (!result.isSuccess()) {
        final TGetDatabaseReq req =
            new TGetDatabaseReq(ROOT_PATH, SchemaConstant.ALL_MATCH_SCOPE_BINARY)
                .setIsTableModel(false)
                .setCanSeeAuditDB(true);
        final TDatabaseSchemaResp databaseSchemaResp = client.getMatchedDatabaseSchemas(req);
        if (databaseSchemaResp.getStatus().getCode()
            == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          // update all database into cache
          updateDatabaseCache(databaseSchemaResp.getDatabaseSchemaMap());
          getDatabaseMap(result, deviceIDs, true);
        }
      }
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  @TreeModel
  public boolean isNeedLastCache(final String database) {
    Boolean needLastCache = database2NeedLastCacheCache.get(database);
    if (Objects.nonNull(needLastCache)) {
      return needLastCache;
    }
    try {
      fetchDatabaseAndUpdateCache(false);
    } catch (final TException | ClientManagerException e) {
      logger.warn(
          DataNodeQueryMessages
              .LOG_FAILED_TO_GET_NEED_LAST_CACHE_INFO_FOR_DATABASE_ARG_WILL_PUT_CACHE_ANYWAY_EXCEPTION_ARG_D5D80E96,
          database,
          e.getMessage());
      return true;
    }
    needLastCache = database2NeedLastCacheCache.get(database);
    return Objects.isNull(needLastCache) || needLastCache;
  }

  /**
   * get all database from configNode and update database cache.
   *
   * @param isTableModel the data model of the requested databases, it must be the model of the
   *     caller, i.e. {@code false} for a tree model caller and {@code true} for a table model one
   */
  private void fetchDatabaseAndUpdateCache(final boolean isTableModel)
      throws ClientManagerException, TException {
    databaseCacheLock.writeLock().lock();
    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TGetDatabaseReq req =
          new TGetDatabaseReq(ROOT_PATH, SchemaConstant.ALL_MATCH_SCOPE_BINARY)
              .setIsTableModel(isTableModel)
              .setCanSeeAuditDB(true);
      final TDatabaseSchemaResp databaseSchemaResp = client.getMatchedDatabaseSchemas(req);
      if (databaseSchemaResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        // update all database into cache
        updateDatabaseCache(databaseSchemaResp.getDatabaseSchemaMap());
      }
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  /**
   * create not existed database and update database cache
   *
   * <p>Tree model only: only tree model databases, i.e. {@code root.__system} and {@code
   * root.__audit}, are created here.
   *
   * @param result the result of get database cache
   * @param deviceIDs the devices that need to hit
   * @param userName the username
   * @throws RuntimeException if failed to create database
   */
  @TreeModel
  private void createDatabaseAndUpdateCache(
      final DatabaseCacheResult<?, ?> result,
      final List<IDeviceID> deviceIDs,
      final String userName)
      throws ClientManagerException, MetadataException, TException {
    databaseCacheLock.writeLock().lock();
    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      // Try to check whether database need to be created
      result.reset();
      // Try to hit database with all missed devices
      getDatabaseMap(result, deviceIDs, false);
      if (!result.isSuccess()) {
        // Try to get database needed to be created from missed device
        final Set<String> databaseNamesNeedCreated = new HashSet<>();
        for (final IDeviceID deviceID : result.getMissedDevices()) {
          if (PathUtils.isStartWith(deviceID, SchemaConstant.SYSTEM_DATABASE)) {
            databaseNamesNeedCreated.add(SchemaConstant.SYSTEM_DATABASE);
          } else if (PathUtils.isStartWith(deviceID, SchemaConstant.AUDIT_DATABASE)) {
            databaseNamesNeedCreated.add(SchemaConstant.AUDIT_DATABASE);
          } else if (PathUtils.isStartWith(deviceID, Audit.TABLE_MODEL_AUDIT_DATABASE)) {
            databaseNamesNeedCreated.add(Audit.TABLE_MODEL_AUDIT_DATABASE);
          } else {
            final PartialPath databaseNameNeedCreated =
                MetaUtils.getDatabasePathByLevel(
                    new PartialPath(deviceID), config.getDefaultDatabaseLevel());
            databaseNamesNeedCreated.add(databaseNameNeedCreated.getFullPath());
          }
        }

        // Try to create databases one by one until done or one database fail
        final Set<String> successFullyCreatedDatabase = new HashSet<>();
        for (final String databaseName : databaseNamesNeedCreated) {
          final long startTime = System.nanoTime();
          try {
            final TSStatus status =
                AuthorityChecker.getAccessControl()
                    .checkCanCreateDatabaseForTree(
                        AuthorityChecker.createIAuditEntity(
                            userName, SessionManager.getInstance().getCurrSession()),
                        new PartialPath(databaseName));
            if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
              throw new IoTDBRuntimeException(status);
            }
          } finally {
            PerformanceOverviewMetrics.getInstance().recordAuthCost(System.nanoTime() - startTime);
          }
          final TDatabaseSchema databaseSchema = new TDatabaseSchema();
          databaseSchema.setName(databaseName);
          databaseSchema.setIsTableModel(false);
          final TSStatus tsStatus = client.setDatabase(databaseSchema);
          if (TSStatusCode.SUCCESS_STATUS.getStatusCode() == tsStatus.getCode()
              || TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode() == tsStatus.getCode()) {
            successFullyCreatedDatabase.add(databaseName);
            // In tree model, if the user creates a conflict database concurrently, for instance,
            // the database created by user is root.db.ss.a, the auto-creation failed database is
            // root.db, we wait till "getOrCreatePartition" to judge if the time series (like
            // root.db.ss.a.e / root.db.ss.a) conflicts with the created database. just do not throw
            // exception here.
          } else if (TSStatusCode.DATABASE_CONFLICT.getStatusCode() != tsStatus.getCode()) {
            // Try to update cache by databases successfully created
            updateDatabaseCache(successFullyCreatedDatabase);
            logger.warn(
                DataNodeQueryMessages.ARG_CACHE_FAILED_TO_CREATE_DATABASE_ARG,
                CacheMetrics.DATABASE_CACHE_NAME,
                databaseName);
            throw new IoTDBRuntimeException(tsStatus.message, tsStatus.code);
          }
        }
        // Try to update database cache when all databases have already been created
        updateDatabaseCache(successFullyCreatedDatabase);
        getDatabaseMap(result, deviceIDs, false);
      }
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  /**
   * create not existed database and update database cache
   *
   * <p>Table model only: the database created here is a table model database.
   *
   * @param database the database
   * @param userName the username
   * @throws RuntimeException if failed to create database
   */
  @TableModel
  private void createDatabaseAndUpdateCache(final String database, final String userName)
      throws ClientManagerException, TException {
    databaseCacheLock.writeLock().lock();
    try (final ConfigNodeClient client =
        configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      long startTime = System.nanoTime();
      try {
        IClientSession clientSession = SessionManager.getInstance().getCurrSession();
        IAuditEntity entity = AuthorityChecker.createIAuditEntity(userName, clientSession);
        AuthorityChecker.getAccessControl().checkCanCreateDatabase(userName, database, entity);
      } finally {
        PerformanceOverviewMetrics.getInstance().recordAuthCost(System.nanoTime() - startTime);
      }
      final TDatabaseSchema databaseSchema = new TDatabaseSchema();
      databaseSchema.setName(database);
      databaseSchema.setIsTableModel(true);
      final TSStatus tsStatus = client.setDatabase(databaseSchema);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() == tsStatus.getCode()
          || TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode() == tsStatus.getCode()) {
        // Try to update cache by databases successfully created
        updateDatabaseCache(Collections.singleton(database));
      } else {
        logger.warn(
            DataNodeQueryMessages.ARG_CACHE_FAILED_TO_CREATE_DATABASE_ARG,
            CacheMetrics.DATABASE_CACHE_NAME,
            database);
        throw new IoTDBRuntimeException(tsStatus.message, tsStatus.code);
      }
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  /**
   * get database map in one try
   *
   * @param result contains result(boolean), failed devices and the map
   * @param deviceIDs the devices that need to hit
   * @param failFast if {@code true}, return when failed. if {@code false}, return when all devices
   *     hit
   */
  private void getDatabaseMap(
      final DatabaseCacheResult<?, ?> result,
      final List<IDeviceID> deviceIDs,
      final boolean failFast) {
    databaseCacheLock.readLock().lock();
    try {
      // reset result before try
      result.reset();
      boolean status = true;
      for (final IDeviceID devicePath : deviceIDs) {
        final String databaseName = getDatabaseName(devicePath);
        if (null == databaseName) {
          if (logger.isDebugEnabled()) {
            logger.debug(
                DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DEVICE_ARG,
                CacheMetrics.DATABASE_CACHE_NAME,
                devicePath);
          }
          status = false;
          if (failFast) {
            break;
          } else {
            result.addMissedDevice(devicePath);
          }
        } else {
          result.put(devicePath, databaseName);
        }
      }
      // setFailed the result when miss
      if (!status) {
        result.setFailed();
      }
      if (logger.isDebugEnabled()) {
        logger.debug(
            DataNodeQueryMessages.ARG_CACHE_HIT_WHEN_SEARCH_DEVICE_ARG,
            CacheMetrics.DATABASE_CACHE_NAME,
            deviceIDs);
      }
      cacheMetrics.record(status, CacheMetrics.DATABASE_CACHE_NAME);
    } finally {
      databaseCacheLock.readLock().unlock();
    }
  }

  private static boolean hasWildcard(final IDeviceID deviceID) {
    for (int i = 0; i < deviceID.segmentNum(); i++) {
      final Object segment = deviceID.segment(i);
      if (segment instanceof String && ((String) segment).contains("*")) {
        // A quoted star is literal. The first segment can contain several path nodes.
        try {
          return new PartialPath(deviceID).hasWildcard();
        } catch (final IllegalPathException e) {
          // Only serve explicit, well-formed paths from the cache.
          return true;
        }
      }
    }
    return false;
  }

  /**
   * get database map in three try
   *
   * @param result contains result, failed devices and map
   * @param deviceIDs the devices that need to hit
   * @param tryToFetch whether try to get all database from confignode
   * @param isAutoCreate whether auto create database when device miss
   * @param userName
   * @param isTableModel the data model of the queried devices; the current callers resolve tree
   *     model devices, because only a tree model device path contains its database
   */
  private void getDatabaseCacheResult(
      final DatabaseCacheResult<?, ?> result,
      final List<IDeviceID> deviceIDs,
      final boolean tryToFetch,
      final boolean isAutoCreate,
      final String userName,
      final boolean isTableModel) {
    if (!isAutoCreate) {
      for (final IDeviceID deviceID : deviceIDs) {
        if (hasWildcard(deviceID)) {
          return;
        }
      }
    }
    // first try to hit database in fast-fail way
    getDatabaseMap(result, deviceIDs, true);
    if (!result.isSuccess() && tryToFetch) {
      try {
        // try to fetch database from config node when miss
        fetchDatabaseAndUpdateCache(result, deviceIDs);
        if (!result.isSuccess()) {
          if (isAutoCreate) {
            // try to auto create database of failed device
            createDatabaseAndUpdateCache(result, deviceIDs, userName);
            if (!result.isSuccess()) {
              throw new StatementAnalyzeException(DataNodeQueryMessages.FAILED_TO_GET_DATABASE_MAP);
            }
          } else {
            // check if it is to auto create the system or audit database
            for (IDeviceID deviceID : deviceIDs) {
              if (!isTableModel && deviceID.startWith("root." + SystemConstant.SYSTEM_PREFIX_KEY)) {
                createDatabaseAndUpdateCache(result, Collections.singletonList(deviceID), userName);
                break;
              }
              if (!isTableModel && deviceID.startWith("root." + SystemConstant.AUDIT_PREFIX_KEY)) {
                createDatabaseAndUpdateCache(result, Collections.singletonList(deviceID), userName);
                break;
              }
            }
          }
        }
      } catch (MetadataException e) {
        throw new IoTDBRuntimeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETDEVICETODATABASE_S_CCA611CC,
                e.getMessage()),
            e.getErrorCode());
      } catch (TException | ClientManagerException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETDEVICETODATABASE_S_CCA611CC,
                e.getMessage()),
            e);
      }
    }
  }

  @TableModel
  public void checkAndAutoCreateDatabase(
      final String database, final boolean isAutoCreate, final String userName) {
    checkAndAutoCreateDatabase(database, isAutoCreate, userName, null);
  }

  @TableModel
  public void checkAndAutoCreateDatabase(
      final String database,
      final boolean isAutoCreate,
      final String userName,
      final MPPQueryContext context) {
    failIfMetadataLeaseFenced();
    boolean isExisted = containsDatabase(database);
    if (!isExisted) {
      final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
      final boolean treeLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
      final boolean tableLockReleased =
          schemaLockManager.releaseReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
      try {
        // try to fetch database from config node when miss
        fetchDatabaseAndUpdateCache(true);
        isExisted = containsDatabase(database);
        if (!isExisted && isAutoCreate) {
          // try to auto create database of failed device
          createDatabaseAndUpdateCache(database, userName);
        }
      } catch (final TException | ClientManagerException e) {
        throw new StatementAnalyzeException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETDEVICETODATABASE_S_CCA611CC,
                e.getMessage()));
      } finally {
        if (treeLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
        }
        if (tableLockReleased) {
          schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
        }
      }
    }
  }

  /**
   * update database cache
   *
   * @param databases names of databases created through local {@code setDatabase} requests. Those
   *     requests leave {@code needLastCache} unset, which is backward-compatibly treated as
   *     enabled.
   */
  public void updateDatabaseCache(final Set<String> databases) {
    databaseCacheLock.writeLock().lock();
    try {
      databases.forEach(
          database -> {
            // The newly created schemas omit needLastCache, whose compatibility default is true.
            database2NeedLastCacheCache.put(database, true);
          });
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  /**
   * update database cache
   *
   * @param databaseMap the database names and need last cache that need to update
   */
  public void updateDatabaseCache(final Map<String, TDatabaseSchema> databaseMap) {
    databaseCacheLock.writeLock().lock();
    try {
      databaseMap.forEach(
          (database, schema) -> {
            final boolean needLastCache = isNeedLastCacheEnabled(schema);
            database2NeedLastCacheCache.put(database, needLastCache);
            if (!needLastCache) {
              TreeDeviceSchemaCacheManager.getInstance().invalidateDatabaseLastCache(database);
            }
          });
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  /** invalidate all database cache */
  public void removeFromDatabaseCache() {
    databaseCacheLock.writeLock().lock();
    try {
      database2NeedLastCacheCache.clear();
    } finally {
      databaseCacheLock.writeLock().unlock();
    }
  }

  // endregion

  // region replicaSet cache

  /**
   * get regionReplicaSet from local and configNode
   *
   * @param consensusGroupIds the ids of consensus group
   * @return List<regionReplicaSet>
   * @throws RuntimeException if failed to get regionReplicaSet from configNode
   * @throws StatementAnalyzeException if there are exception when try to get latestRegionRouteMap
   */
  public List<TRegionReplicaSet> getRegionReplicaSet(List<TConsensusGroupId> consensusGroupIds) {
    if (consensusGroupIds.isEmpty()) {
      return Collections.emptyList();
    }
    List<TRegionReplicaSet> result;
    // try to get regionReplicaSet from cache
    regionReplicaSetLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      result = getRegionReplicaSetInternal(consensusGroupIds);
    } finally {
      regionReplicaSetLock.readLock().unlock();
    }
    if (result.isEmpty()) {
      // if not hit then try to get regionReplicaSet from configNode
      regionReplicaSetLock.writeLock().lock();
      try {
        // double check after getting the write lock
        result = getRegionReplicaSetInternal(consensusGroupIds);
        if (result.isEmpty()) {
          try (ConfigNodeClient client =
              configNodeClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
            TRegionRouteMapResp resp = client.getLatestRegionRouteMap();
            if (TSStatusCode.SUCCESS_STATUS.getStatusCode() == resp.getStatus().getCode()) {
              updateGroupIdToReplicaSetMap(resp.getTimestamp(), resp.getRegionRouteMap());
            } else {
              logger.warn(
                  DataNodeQueryMessages
                      .UNEXPECTED_ERROR_WHEN_GETREGIONREPLICASET_STATUS_ARG_REGIONMAP_ARG,
                  resp.getStatus(),
                  resp.getRegionRouteMap());
            }
            result = getRegionReplicaSetInternal(consensusGroupIds);
            // if configNode don't have then will throw RuntimeException
            if (result.isEmpty()) {
              // failed to get RegionReplicaSet from configNode
              throw new RuntimeException(
                  String.format(
                      DataNodeQueryMessages
                          .QUERY_EXCEPTION_FAILED_TO_GET_REPLICASET_OF_CONSENSUS_GROUPS_IDS_S_CC30C7A6,
                      consensusGroupIds));
            }
          } catch (ClientManagerException | TException e) {
            throw new StatementAnalyzeException(
                String.format(
                    DataNodeQueryMessages
                        .QUERY_EXCEPTION_AN_ERROR_OCCURRED_WHEN_EXECUTING_GETREGIONREPLICASET_S_370D5526,
                    e.getMessage()));
          }
        }
      } finally {
        regionReplicaSetLock.writeLock().unlock();
      }
    }
    // try to get regionReplicaSet by consensusGroupId
    return result;
  }

  private List<TRegionReplicaSet> getRegionReplicaSetInternal(
      List<TConsensusGroupId> consensusGroupIds) {
    List<TRegionReplicaSet> result = new ArrayList<>(consensusGroupIds.size());
    for (TConsensusGroupId groupId : consensusGroupIds) {
      TRegionReplicaSet replicaSet = groupIdToReplicaSetMap.get(groupId);
      if (replicaSet != null) {
        result.add(replicaSet);
      } else {
        return Collections.emptyList();
      }
    }
    return result;
  }

  /**
   * update regionReplicaSetMap according to timestamp
   *
   * @param timestamp the timestamp of map that need to update
   * @param map consensusGroupId to regionReplicaSet map
   * @return {@code true} if update successfully or false when map is not latest
   */
  public boolean updateGroupIdToReplicaSetMap(
      long timestamp, Map<TConsensusGroupId, TRegionReplicaSet> map) {
    regionReplicaSetLock.writeLock().lock();
    try {
      boolean result = (timestamp == latestUpdateTime.accumulateAndGet(timestamp, Math::max));
      // if timestamp is greater than latestUpdateTime, then update
      if (result) {
        groupIdToReplicaSetMap.clear();
        groupIdToReplicaSetMap.putAll(map);
      }
      return result;
    } finally {
      regionReplicaSetLock.writeLock().unlock();
    }
  }

  /** invalidate replicaSetCache */
  public void invalidReplicaSetCache() {
    regionReplicaSetLock.writeLock().lock();
    try {
      groupIdToReplicaSetMap.clear();
    } finally {
      regionReplicaSetLock.writeLock().unlock();
    }
  }

  /** invalidate the replicaSetCache of one region */
  public void invalidReplicaSetCache(final TConsensusGroupId regionId) {
    regionReplicaSetLock.writeLock().lock();
    try {
      groupIdToReplicaSetMap.remove(regionId);
    } finally {
      regionReplicaSetLock.writeLock().unlock();
    }
  }

  // endregion

  // region schema partition cache

  /**
   * get schemaPartition
   *
   * @param databaseToDeviceMap database to devices map
   * @return SchemaPartition of databaseToDeviceMap
   */
  public SchemaPartition getSchemaPartition(
      final Map<String, List<IDeviceID>> databaseToDeviceMap) {
    schemaPartitionCacheLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      if (databaseToDeviceMap.isEmpty()) {
        cacheMetrics.record(false, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
        return null;
      }
      final Map<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> schemaPartitionMap =
          new HashMap<>();
      // check cache for each database
      for (final Map.Entry<String, List<IDeviceID>> entry : databaseToDeviceMap.entrySet()) {
        final String databaseName = entry.getKey();
        final Map<TSeriesPartitionSlot, TRegionReplicaSet> regionReplicaSetMap =
            schemaPartitionMap.computeIfAbsent(databaseName, k -> new HashMap<>());
        final SchemaPartitionTable schemaPartitionTable =
            schemaPartitionCache.getIfPresent(databaseName);
        if (null == schemaPartitionTable) {
          // if database not find, then return cache miss.
          if (logger.isDebugEnabled()) {
            logger.debug(
                DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DATABASE_ARG,
                CacheMetrics.SCHEMA_PARTITION_CACHE_NAME,
                databaseName);
          }
          cacheMetrics.record(false, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
          return null;
        }
        final Map<TSeriesPartitionSlot, TConsensusGroupId> map =
            schemaPartitionTable.getSchemaPartitionMap();
        // check cache for each device
        List<TSeriesPartitionSlot> seriesPartitionSlots = new ArrayList<>(entry.getValue().size());
        List<TConsensusGroupId> consensusGroupIds = new ArrayList<>(entry.getValue().size());
        for (final IDeviceID device : entry.getValue()) {
          final TSeriesPartitionSlot seriesPartitionSlot =
              partitionExecutor.getSeriesPartitionSlot(device);
          if (!map.containsKey(seriesPartitionSlot)) {
            // if one device not find, then return cache miss.
            if (logger.isDebugEnabled()) {
              logger.debug(
                  DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DEVICE_ARG,
                  CacheMetrics.SCHEMA_PARTITION_CACHE_NAME,
                  device);
            }
            cacheMetrics.record(false, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
            return null;
          }
          seriesPartitionSlots.add(seriesPartitionSlot);
          consensusGroupIds.add(map.get(seriesPartitionSlot));
        }
        List<TRegionReplicaSet> replicaSets = getRegionReplicaSet(consensusGroupIds);
        for (int i = 0; i < replicaSets.size(); i++) {
          regionReplicaSetMap.put(seriesPartitionSlots.get(i), replicaSets.get(i));
        }
      }
      if (logger.isDebugEnabled()) {
        logger.debug(DataNodeQueryMessages.CACHE_HIT, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
      }
      // cache hit
      cacheMetrics.record(true, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
      return new SchemaPartition(
          schemaPartitionMap, seriesSlotExecutorName, seriesPartitionSlotNum);
    } finally {
      schemaPartitionCacheLock.readLock().unlock();
    }
  }

  /**
   * get schemaPartition
   *
   * @param database database
   * @return SchemaPartition of databaseToDeviceMap
   */
  public SchemaPartition getSchemaPartition(String database) {
    schemaPartitionCacheLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      SchemaPartitionTable schemaPartitionTable = schemaPartitionCache.getIfPresent(database);
      if (null == schemaPartitionTable) {
        // if database not find, then return cache miss.
        if (logger.isDebugEnabled()) {
          logger.debug(
              DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DATABASE_ARG,
              CacheMetrics.SCHEMA_PARTITION_CACHE_NAME,
              database);
        }
        cacheMetrics.record(false, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
        return null;
      }
      Map<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> schemaPartitionMap =
          new HashMap<>();
      Map<TSeriesPartitionSlot, TRegionReplicaSet> regionReplicaSetMap =
          schemaPartitionMap.computeIfAbsent(database, k -> new HashMap<>());

      Map<TSeriesPartitionSlot, TConsensusGroupId> orderedMap =
          new LinkedHashMap<>(schemaPartitionTable.getSchemaPartitionMap());
      List<TConsensusGroupId> orderedGroupIds = new ArrayList<>(orderedMap.values());
      List<TRegionReplicaSet> regionReplicaSets = getRegionReplicaSet(orderedGroupIds);

      int index = 0;
      for (Map.Entry<TSeriesPartitionSlot, TConsensusGroupId> entry : orderedMap.entrySet()) {
        regionReplicaSetMap.put(entry.getKey(), regionReplicaSets.get(index++));
      }

      if (logger.isDebugEnabled()) {
        logger.debug(DataNodeQueryMessages.CACHE_HIT, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
      }
      // cache hit
      cacheMetrics.record(true, CacheMetrics.SCHEMA_PARTITION_CACHE_NAME);
      return new SchemaPartition(
          schemaPartitionMap, seriesSlotExecutorName, seriesPartitionSlotNum);
    } finally {
      schemaPartitionCacheLock.readLock().unlock();
    }
  }

  /**
   * update schemaPartitionCache by schemaPartition.
   *
   * @param schemaPartitionTable database to SeriesPartitionSlot to ConsensusGroupId map
   */
  public void updateSchemaPartitionCache(
      final Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable) {
    schemaPartitionCacheLock.writeLock().lock();
    try {
      updateSchemaPartitionCacheInternal(schemaPartitionTable);
    } finally {
      schemaPartitionCacheLock.writeLock().unlock();
    }
  }

  public boolean updateSchemaPartitionCache(
      final Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable,
      final long expectedGeneration) {
    schemaPartitionCacheLock.writeLock().lock();
    try {
      if (schemaPartitionCacheGeneration.get() != expectedGeneration) {
        return false;
      }
      updateSchemaPartitionCacheInternal(schemaPartitionTable);
      return true;
    } finally {
      schemaPartitionCacheLock.writeLock().unlock();
    }
  }

  public long getSchemaPartitionCacheGeneration() {
    return schemaPartitionCacheGeneration.get();
  }

  private void updateSchemaPartitionCacheInternal(
      final Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable) {
    for (final Map.Entry<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> entry1 :
        schemaPartitionTable.entrySet()) {
      final String databaseName = entry1.getKey();
      SchemaPartitionTable result = schemaPartitionCache.getIfPresent(databaseName);
      if (null == result) {
        result = new SchemaPartitionTable();
        schemaPartitionCache.put(databaseName, result);
      }
      final Map<TSeriesPartitionSlot, TConsensusGroupId> seriesPartitionSlotTConsensusGroupIdMap =
          result.getSchemaPartitionMap();
      seriesPartitionSlotTConsensusGroupIdMap.putAll(entry1.getValue());
    }
  }

  /** invalid all schemaPartitionCache */
  public void invalidAllSchemaPartitionCache() {
    schemaPartitionCacheLock.writeLock().lock();
    try {
      schemaPartitionCacheGeneration.incrementAndGet();
      schemaPartitionCache.invalidateAll();
    } finally {
      schemaPartitionCacheLock.writeLock().unlock();
    }
  }

  // endregion

  // region data partition cache

  /**
   * get dataPartition by query param map
   *
   * @param databaseToQueryParamsMap database to dataPartitionQueryParam map
   * @return DataPartition of databaseToQueryParamsMap
   */
  public DataPartition getDataPartition(
      Map<String, List<DataPartitionQueryParam>> databaseToQueryParamsMap) {
    dataPartitionCacheLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      if (databaseToQueryParamsMap.isEmpty()) {
        cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
        return null;
      }

      final Set<TConsensusGroupId> allConsensusGroupIds = new HashSet<>();
      final Map<TConsensusGroupId, HashSet<TimeSlotRegionInfo>> consensusGroupToTimeSlotMap =
          new HashMap<>();

      for (final Map.Entry<String, List<DataPartitionQueryParam>> entry :
          databaseToQueryParamsMap.entrySet()) {
        final String databaseName = entry.getKey();
        final List<DataPartitionQueryParam> params = entry.getValue();

        if (params == null || params.isEmpty()) {
          cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
          return null;
        }

        final DataPartitionTable dataPartitionTable = dataPartitionCache.getIfPresent(databaseName);
        if (dataPartitionTable == null) {
          if (logger.isDebugEnabled()) {
            logger.debug(
                DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DATABASE_ARG,
                CacheMetrics.DATA_PARTITION_CACHE_NAME,
                databaseName);
          }
          cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
          return null;
        }

        final Map<TSeriesPartitionSlot, SeriesPartitionTable> cachedDatabasePartitionMap =
            dataPartitionTable.getDataPartitionMap();
        for (final DataPartitionQueryParam param : params) {
          if (param.getDeviceID() == null) {
            return null;
          }
          final TSeriesPartitionSlot seriesPartitionSlot =
              partitionExecutor.getSeriesPartitionSlot(param.getDeviceID());
          final SeriesPartitionTable cachedSeriesPartitionTable =
              cachedDatabasePartitionMap.get(seriesPartitionSlot);
          if (cachedSeriesPartitionTable == null) {
            if (logger.isDebugEnabled()) {
              logger.debug(
                  DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_DEVICE_ARG,
                  CacheMetrics.DATA_PARTITION_CACHE_NAME,
                  param.getDeviceID());
            }
            cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
            return null;
          }

          final Map<TTimePartitionSlot, List<TConsensusGroupId>> cachedTimePartitionSlot =
              cachedSeriesPartitionTable.getSeriesPartitionMap();
          if (param.getTimePartitionSlotList().isEmpty()) {
            return null;
          }
          for (final TTimePartitionSlot timePartitionSlot : param.getTimePartitionSlotList()) {
            final List<TConsensusGroupId> cachedConsensusGroupIds =
                cachedTimePartitionSlot.get(timePartitionSlot);
            if (cachedConsensusGroupIds == null
                || cachedConsensusGroupIds.isEmpty()
                || timePartitionSlot == null) {
              if (logger.isDebugEnabled()) {
                logger.debug(
                    DataNodeQueryMessages.ARG_CACHE_MISS_WHEN_SEARCH_TIME_PARTITION_ARG,
                    CacheMetrics.DATA_PARTITION_CACHE_NAME,
                    timePartitionSlot);
              }
              cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
              return null;
            }

            for (final TConsensusGroupId groupId : cachedConsensusGroupIds) {
              allConsensusGroupIds.add(groupId);
              consensusGroupToTimeSlotMap
                  .computeIfAbsent(groupId, key -> new HashSet<>())
                  .add(
                      new TimeSlotRegionInfo(databaseName, seriesPartitionSlot, timePartitionSlot));
            }
          }
        }
      }

      final List<TConsensusGroupId> consensusGroupIds = new ArrayList<>(allConsensusGroupIds);
      final List<TRegionReplicaSet> allRegionReplicaSets = getRegionReplicaSet(consensusGroupIds);
      final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
          dataPartitionMap = new HashMap<>();
      for (int i = 0; i < allRegionReplicaSets.size(); i++) {
        final TConsensusGroupId groupId = consensusGroupIds.get(i);
        final TRegionReplicaSet replicaSet = allRegionReplicaSets.get(i);
        for (final TimeSlotRegionInfo info : consensusGroupToTimeSlotMap.get(groupId)) {
          dataPartitionMap
              .computeIfAbsent(info.databaseName, key -> new HashMap<>())
              .computeIfAbsent(info.seriesPartitionSlot, key -> new HashMap<>())
              .computeIfAbsent(info.timePartitionSlot, key -> new ArrayList<>())
              .add(replicaSet);
        }
      }
      if (logger.isDebugEnabled()) {
        logger.debug(DataNodeQueryMessages.CACHE_HIT, CacheMetrics.DATA_PARTITION_CACHE_NAME);
      }
      cacheMetrics.record(true, CacheMetrics.DATA_PARTITION_CACHE_NAME);
      return new DataPartition(dataPartitionMap, seriesSlotExecutorName, seriesPartitionSlotNum);
    } finally {
      dataPartitionCacheLock.readLock().unlock();
    }
  }

  public DataPartition getCachedDataPartition(
      final Map<String, List<DataPartitionQueryParam>> databaseToQueryParamsMap) {
    final Set<TConsensusGroupId> allConsensusGroupIds = new HashSet<>();
    final Map<TConsensusGroupId, HashSet<TimeSlotRegionInfo>> consensusGroupToTimeSlotMap =
        new HashMap<>();

    dataPartitionCacheLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      if (databaseToQueryParamsMap.isEmpty()) {
        return null;
      }
      for (final Map.Entry<String, List<DataPartitionQueryParam>> entry :
          databaseToQueryParamsMap.entrySet()) {
        final DataPartitionTable dataPartitionTable =
            dataPartitionCache.getIfPresent(entry.getKey());
        if (dataPartitionTable == null || entry.getValue() == null || entry.getValue().isEmpty()) {
          return null;
        }
        for (final DataPartitionQueryParam param : entry.getValue()) {
          if (param == null
              || param.getDeviceID() == null
              || param.getTimePartitionSlotList().isEmpty()) {
            return null;
          }
          final TSeriesPartitionSlot seriesPartitionSlot =
              partitionExecutor.getSeriesPartitionSlot(param.getDeviceID());
          final SeriesPartitionTable seriesPartitionTable =
              dataPartitionTable.getDataPartitionMap().get(seriesPartitionSlot);
          if (seriesPartitionTable == null) {
            return null;
          }
          for (final TTimePartitionSlot timePartitionSlot : param.getTimePartitionSlotList()) {
            if (timePartitionSlot == null) {
              return null;
            }
            final List<TConsensusGroupId> consensusGroupIds =
                seriesPartitionTable.getSeriesPartitionMap().get(timePartitionSlot);
            if (consensusGroupIds == null || consensusGroupIds.isEmpty()) {
              return null;
            }
            for (final TConsensusGroupId consensusGroupId : consensusGroupIds) {
              allConsensusGroupIds.add(consensusGroupId);
              consensusGroupToTimeSlotMap
                  .computeIfAbsent(consensusGroupId, key -> new HashSet<>())
                  .add(
                      new TimeSlotRegionInfo(
                          entry.getKey(), seriesPartitionSlot, timePartitionSlot));
            }
          }
        }
      }
    } finally {
      dataPartitionCacheLock.readLock().unlock();
    }

    if (allConsensusGroupIds.isEmpty()) {
      return null;
    }
    final Map<TConsensusGroupId, TRegionReplicaSet> cachedReplicaSets = new HashMap<>();
    regionReplicaSetLock.readLock().lock();
    try {
      for (final TConsensusGroupId consensusGroupId : allConsensusGroupIds) {
        final TRegionReplicaSet replicaSet = groupIdToReplicaSetMap.get(consensusGroupId);
        if (replicaSet == null) {
          return null;
        }
        cachedReplicaSets.put(consensusGroupId, replicaSet);
      }
    } finally {
      regionReplicaSetLock.readLock().unlock();
    }

    final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
        dataPartitionMap = new HashMap<>();
    for (final TConsensusGroupId consensusGroupId : allConsensusGroupIds) {
      final TRegionReplicaSet replicaSet = cachedReplicaSets.get(consensusGroupId);
      for (final TimeSlotRegionInfo info : consensusGroupToTimeSlotMap.get(consensusGroupId)) {
        dataPartitionMap
            .computeIfAbsent(info.databaseName, key -> new HashMap<>())
            .computeIfAbsent(info.seriesPartitionSlot, key -> new HashMap<>())
            .computeIfAbsent(info.timePartitionSlot, key -> new ArrayList<>())
            .add(replicaSet);
      }
    }
    if (logger.isDebugEnabled()) {
      logger.debug(DataNodeQueryMessages.CACHE_HIT, CacheMetrics.DATA_PARTITION_CACHE_NAME);
    }
    cacheMetrics.record(true, CacheMetrics.DATA_PARTITION_CACHE_NAME);
    return new DataPartition(dataPartitionMap, seriesSlotExecutorName, seriesPartitionSlotNum);
  }

  public DataPartition getDataPartition(
      final String database,
      final Set<TSeriesPartitionSlot> seriesPartitionSlots,
      final List<TTimePartitionSlot> timePartitionSlots) {
    final Map<TSeriesPartitionSlot, List<TTimePartitionSlot>> querySlots = new HashMap<>();
    for (final TSeriesPartitionSlot seriesPartitionSlot : seriesPartitionSlots) {
      querySlots.put(seriesPartitionSlot, timePartitionSlots);
    }
    return getDataPartitionBySlots(Collections.singletonMap(database, querySlots));
  }

  private DataPartition getDataPartitionBySlots(
      final Map<String, Map<TSeriesPartitionSlot, List<TTimePartitionSlot>>> querySlots) {
    dataPartitionCacheLock.readLock().lock();
    try {
      failIfMetadataLeaseFenced();
      if (querySlots.isEmpty()) {
        cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
        return null;
      }
      final Set<TConsensusGroupId> allConsensusGroupIds = new HashSet<>();
      final Map<TConsensusGroupId, HashSet<TimeSlotRegionInfo>> consensusGroupToTimeSlotMap =
          new HashMap<>();
      for (final Map.Entry<String, Map<TSeriesPartitionSlot, List<TTimePartitionSlot>>>
          databaseEntry : querySlots.entrySet()) {
        final DataPartitionTable dataPartitionTable =
            dataPartitionCache.getIfPresent(databaseEntry.getKey());
        if (dataPartitionTable == null || databaseEntry.getValue().isEmpty()) {
          cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
          return null;
        }
        for (final Map.Entry<TSeriesPartitionSlot, List<TTimePartitionSlot>> seriesEntry :
            databaseEntry.getValue().entrySet()) {
          final SeriesPartitionTable cachedSeriesPartitionTable =
              dataPartitionTable.getDataPartitionMap().get(seriesEntry.getKey());
          if (cachedSeriesPartitionTable == null || seriesEntry.getValue().isEmpty()) {
            cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
            return null;
          }
          for (final TTimePartitionSlot timePartitionSlot : seriesEntry.getValue()) {
            final List<TConsensusGroupId> cachedConsensusGroupIds =
                cachedSeriesPartitionTable.getSeriesPartitionMap().get(timePartitionSlot);
            if (cachedConsensusGroupIds == null || cachedConsensusGroupIds.isEmpty()) {
              cacheMetrics.record(false, CacheMetrics.DATA_PARTITION_CACHE_NAME);
              return null;
            }
            for (final TConsensusGroupId groupId : cachedConsensusGroupIds) {
              allConsensusGroupIds.add(groupId);
              consensusGroupToTimeSlotMap
                  .computeIfAbsent(groupId, key -> new HashSet<>())
                  .add(
                      new TimeSlotRegionInfo(
                          databaseEntry.getKey(), seriesEntry.getKey(), timePartitionSlot));
            }
          }
        }
      }

      final List<TConsensusGroupId> consensusGroupIds = new ArrayList<>(allConsensusGroupIds);
      final List<TRegionReplicaSet> allRegionReplicaSets = getRegionReplicaSet(consensusGroupIds);
      final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
          dataPartitionMap = new HashMap<>();
      for (int i = 0; i < allRegionReplicaSets.size(); i++) {
        final TConsensusGroupId groupId = consensusGroupIds.get(i);
        final TRegionReplicaSet replicaSet = allRegionReplicaSets.get(i);
        for (final TimeSlotRegionInfo info : consensusGroupToTimeSlotMap.get(groupId)) {
          dataPartitionMap
              .computeIfAbsent(info.databaseName, key -> new HashMap<>())
              .computeIfAbsent(info.seriesPartitionSlot, key -> new HashMap<>())
              .computeIfAbsent(info.timePartitionSlot, key -> new ArrayList<>())
              .add(replicaSet);
        }
      }
      if (logger.isDebugEnabled()) {
        logger.debug(DataNodeQueryMessages.CACHE_HIT, CacheMetrics.DATA_PARTITION_CACHE_NAME);
      }
      cacheMetrics.record(true, CacheMetrics.DATA_PARTITION_CACHE_NAME);
      return new DataPartition(dataPartitionMap, seriesSlotExecutorName, seriesPartitionSlotNum);
    } finally {
      dataPartitionCacheLock.readLock().unlock();
    }
  }

  private static class TimeSlotRegionInfo {
    final String databaseName;
    final TSeriesPartitionSlot seriesPartitionSlot;
    final TTimePartitionSlot timePartitionSlot;

    TimeSlotRegionInfo(
        String databaseName,
        TSeriesPartitionSlot seriesPartitionSlot,
        TTimePartitionSlot timePartitionSlot) {
      this.databaseName = databaseName;
      this.seriesPartitionSlot = seriesPartitionSlot;
      this.timePartitionSlot = timePartitionSlot;
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }

      TimeSlotRegionInfo that = (TimeSlotRegionInfo) o;
      return Objects.equals(databaseName, that.databaseName)
          && Objects.equals(seriesPartitionSlot, that.seriesPartitionSlot)
          && Objects.equals(timePartitionSlot, that.timePartitionSlot);
    }

    @Override
    public int hashCode() {
      int result = Objects.hashCode(databaseName);
      result = 31 * result + Objects.hashCode(seriesPartitionSlot);
      result = 31 * result + Objects.hashCode(timePartitionSlot);
      return result;
    }
  }

  /**
   * update dataPartitionCache by dataPartition
   *
   * @param dataPartitionTable database to seriesPartitionSlot to timePartitionSlot to
   *     ConsensusGroupId map
   */
  public void updateDataPartitionCache(
      Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
          dataPartitionTable) {
    dataPartitionCacheLock.writeLock().lock();
    try {
      updateDataPartitionCacheInternal(dataPartitionTable);
    } finally {
      dataPartitionCacheLock.writeLock().unlock();
    }
  }

  public boolean updateDataPartitionCache(
      Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
          dataPartitionTable,
      final long expectedGeneration) {
    dataPartitionCacheLock.writeLock().lock();
    try {
      if (dataPartitionCacheGeneration.get() != expectedGeneration) {
        return false;
      }
      updateDataPartitionCacheInternal(dataPartitionTable);
      return true;
    } finally {
      dataPartitionCacheLock.writeLock().unlock();
    }
  }

  public long getDataPartitionCacheGeneration() {
    return dataPartitionCacheGeneration.get();
  }

  private void updateDataPartitionCacheInternal(
      Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
          dataPartitionTable) {
    for (Map.Entry<
            String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        entry1 : dataPartitionTable.entrySet()) {
      String databaseName = entry1.getKey();
      if (null != databaseName) {
        DataPartitionTable result = dataPartitionCache.getIfPresent(databaseName);
        boolean needToUpdateCache = (null == result);
        if (needToUpdateCache) {
          result = new DataPartitionTable();
        }
        Map<TSeriesPartitionSlot, SeriesPartitionTable> seriesPartitionSlotSeriesPartitionTableMap =
            result.getDataPartitionMap();
        for (Map.Entry<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>
            entry2 : entry1.getValue().entrySet()) {
          TSeriesPartitionSlot seriesPartitionSlot = entry2.getKey();
          if (null != seriesPartitionSlot) {
            SeriesPartitionTable seriesPartitionTable;
            if (!seriesPartitionSlotSeriesPartitionTableMap.containsKey(seriesPartitionSlot)) {
              // if device not exists, then add new seriesPartitionTable
              seriesPartitionTable = new SeriesPartitionTable(entry2.getValue());
              seriesPartitionSlotSeriesPartitionTableMap.put(
                  seriesPartitionSlot, seriesPartitionTable);
            } else {
              // if device exists, then merge
              seriesPartitionTable =
                  seriesPartitionSlotSeriesPartitionTableMap.get(seriesPartitionSlot);
              Map<TTimePartitionSlot, List<TConsensusGroupId>> result3 =
                  seriesPartitionTable.getSeriesPartitionMap();
              result3.putAll(entry2.getValue());
            }
          }
        }
        if (needToUpdateCache) {
          dataPartitionCache.put(databaseName, result);
        }
      }
    }
  }

  /** invalid all dataPartitionCache */
  public void invalidAllDataPartitionCache() {
    dataPartitionCacheLock.writeLock().lock();
    try {
      dataPartitionCacheGeneration.incrementAndGet();
      dataPartitionCache.invalidateAll();
    } finally {
      dataPartitionCacheLock.writeLock().unlock();
    }
  }

  // endregion

  public void invalidAllCache() {
    if (logger.isDebugEnabled()) {
      logger.debug(DataNodeQueryMessages.PARTITION_CACHE_INVALID);
    }
    removeFromDatabaseCache();
    invalidAllDataPartitionCache();
    invalidAllSchemaPartitionCache();
    invalidReplicaSetCache();
    if (logger.isDebugEnabled()) {
      logger.debug(DataNodeQueryMessages.PARTITION_CACHE_IS_INVALID, this);
    }
  }

  @Override
  public String toString() {
    return "PartitionCache{"
        + ", databaseCache="
        + database2NeedLastCacheCache
        + ", replicaSetCache="
        + groupIdToReplicaSetMap
        + ", schemaPartitionCache="
        + schemaPartitionCache
        + ", dataPartitionCache="
        + dataPartitionCache
        + '}';
  }
}
