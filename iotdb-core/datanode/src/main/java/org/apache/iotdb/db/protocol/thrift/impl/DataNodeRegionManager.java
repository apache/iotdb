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

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.consensus.common.Peer;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.consensus.exception.ConsensusGroupAlreadyExistException;
import org.apache.iotdb.consensus.exception.ConsensusGroupNotExistException;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.source.schemaregion.SchemaRegionListeningQueue;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * This class takes the responsibility of managing regions, executing PlanNode of write type on
 * according regions and controlling the execution concurrency.
 */
public class DataNodeRegionManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(DataNodeRegionManager.class);

  private final SchemaEngine schemaEngine = SchemaEngine.getInstance();
  private final StorageEngine storageEngine = StorageEngine.getInstance();

  private final Map<SchemaRegionId, ReentrantReadWriteLock> schemaRegionLockMap =
      new ConcurrentHashMap<>();
  private final Map<DataRegionId, ReentrantReadWriteLock> dataRegionLockMap =
      new ConcurrentHashMap<>();
  private final Map<ConsensusGroupId, RegionOperationLock> regionOperationLocks = new HashMap<>();

  private static class RegionOperationLock {
    private final ReentrantLock lock = new ReentrantLock();
    private int users;
  }

  private static class DataNodeRegionManagerHolder {
    private static final DataNodeRegionManager INSTANCE = new DataNodeRegionManager();

    private DataNodeRegionManagerHolder() {}
  }

  public static DataNodeRegionManager getInstance() {
    return DataNodeRegionManagerHolder.INSTANCE;
  }

  public void init() {
    schemaEngine
        .getAllSchemaRegions()
        .forEach(
            schemaRegion ->
                schemaRegionLockMap.put(
                    schemaRegion.getSchemaRegionId(), new ReentrantReadWriteLock(false)));

    storageEngine
        .getAllDataRegionIds()
        .forEach(
            dataRegionId -> dataRegionLockMap.put(dataRegionId, new ReentrantReadWriteLock(false)));
  }

  public void clear() {
    schemaRegionLockMap.clear();
    dataRegionLockMap.clear();
  }

  private DataNodeRegionManager() {}

  private <T> T withRegionOperationLock(
      final ConsensusGroupId regionId, final Supplier<T> operation) {
    final RegionOperationLock regionOperationLock;
    synchronized (regionOperationLocks) {
      regionOperationLock =
          regionOperationLocks.computeIfAbsent(regionId, ignored -> new RegionOperationLock());
      regionOperationLock.users++;
    }
    regionOperationLock.lock.lock();
    try {
      return operation.get();
    } finally {
      regionOperationLock.lock.unlock();
      synchronized (regionOperationLocks) {
        regionOperationLock.users--;
        if (regionOperationLock.users == 0) {
          regionOperationLocks.remove(regionId, regionOperationLock);
        }
      }
    }
  }

  public ReentrantReadWriteLock getRegionLock(ConsensusGroupId consensusGroupId) {
    return consensusGroupId instanceof DataRegionId
        ? dataRegionLockMap.get(consensusGroupId)
        : schemaRegionLockMap.get(consensusGroupId);
  }

  public TSStatus createSchemaRegion(
      final TRegionReplicaSet regionReplicaSet, final String database) {
    final SchemaRegionId schemaRegionId =
        new SchemaRegionId(regionReplicaSet.getRegionId().getId());
    return withRegionOperationLock(
        schemaRegionId,
        () -> createSchemaRegionWithLock(regionReplicaSet, database, schemaRegionId));
  }

  private TSStatus createSchemaRegionWithLock(
      final TRegionReplicaSet regionReplicaSet,
      final String database,
      final SchemaRegionId schemaRegionId) {
    TSStatus tsStatus;
    boolean schemaRegionCreated = false;
    try {
      schemaRegionCreated = schemaEngine.createSchemaRegionAndReportNew(database, schemaRegionId);
      schemaRegionLockMap.putIfAbsent(schemaRegionId, new ReentrantReadWriteLock(false));
      final List<Peer> peers = new ArrayList<>();
      for (final TDataNodeLocation dataNodeLocation : regionReplicaSet.getDataNodeLocations()) {
        final TEndPoint endpoint =
            new TEndPoint(
                dataNodeLocation.getSchemaRegionConsensusEndPoint().getIp(),
                dataNodeLocation.getSchemaRegionConsensusEndPoint().getPort());
        peers.add(new Peer(schemaRegionId, dataNodeLocation.getDataNodeId(), endpoint));
      }
      SchemaRegionConsensusImpl.getInstance().createLocalPeer(schemaRegionId, peers);
      tsStatus = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (final IllegalPathException e1) {
      LOGGER.error(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH, database);
      tsStatus = new TSStatus(TSStatusCode.ILLEGAL_PATH.getStatusCode());
      tsStatus.setMessage(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH_MSG);
    } catch (final MetadataException e2) {
      if (LoggerPeriodicalLogReducer.shouldLog(
          DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED_FMT,
          e2.getClass().getName() + String.valueOf(e2.getMessage()))) {
        LOGGER.error(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED, database, e2.getMessage());
      }
      tsStatus = new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode());
      tsStatus.setMessage(
          String.format(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED_FMT, e2.getMessage()));
    } catch (final ConsensusGroupAlreadyExistException e) {
      tsStatus = new TSStatus(TSStatusCode.REGION_ALREADY_EXISTS.getStatusCode());
      tsStatus.setMessage(
          String.format(
              DataNodeMiscMessages.SCHEMA_REGION_ALREADY_EXISTS_FMT, schemaRegionId.getId()));
    } catch (final ConsensusException e) {
      if (schemaRegionCreated) {
        rollbackSchemaRegionCreation(schemaRegionId, database, e);
      }
      tsStatus = new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode());
      tsStatus.setMessage(e.getMessage());
    } catch (final RuntimeException e) {
      if (schemaRegionCreated) {
        rollbackSchemaRegionCreation(schemaRegionId, database, e);
      }
      throw e;
    }
    return tsStatus;
  }

  public TSStatus createDataRegion(TRegionReplicaSet regionReplicaSet, String database) {
    DataRegionId dataRegionId = new DataRegionId(regionReplicaSet.getRegionId().getId());
    return withRegionOperationLock(
        dataRegionId, () -> createDataRegionWithLock(regionReplicaSet, database, dataRegionId));
  }

  private TSStatus createDataRegionWithLock(
      TRegionReplicaSet regionReplicaSet, String database, DataRegionId dataRegionId) {
    TSStatus tsStatus;
    boolean dataRegionCreated = false;
    try {
      dataRegionCreated = storageEngine.createDataRegionAndReportNew(dataRegionId, database);
      dataRegionLockMap.putIfAbsent(dataRegionId, new ReentrantReadWriteLock(false));
      List<Peer> peers = new ArrayList<>();
      for (TDataNodeLocation dataNodeLocation : regionReplicaSet.getDataNodeLocations()) {
        TEndPoint endpoint =
            new TEndPoint(
                dataNodeLocation.getDataRegionConsensusEndPoint().getIp(),
                dataNodeLocation.getDataRegionConsensusEndPoint().getPort());
        peers.add(new Peer(dataRegionId, dataNodeLocation.getDataNodeId(), endpoint));
      }
      DataRegionConsensusImpl.getInstance().createLocalPeer(dataRegionId, peers);
      tsStatus = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (DataRegionException e) {
      LOGGER.error(DataNodeMiscMessages.CREATE_DATA_REGION_FAILED, database, e.getMessage());
      tsStatus = new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode());
      tsStatus.setMessage(
          String.format(DataNodeMiscMessages.CREATE_DATA_REGION_FAILED_FMT, e.getMessage()));
    } catch (ConsensusGroupAlreadyExistException e) {
      tsStatus = new TSStatus(TSStatusCode.REGION_ALREADY_EXISTS.getStatusCode());
      tsStatus.setMessage(
          String.format(DataNodeMiscMessages.DATA_REGION_ALREADY_EXISTS_FMT, dataRegionId.getId()));
    } catch (ConsensusException e) {
      if (dataRegionCreated) {
        rollbackDataRegionCreation(dataRegionId, database, e);
      }
      tsStatus = new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode());
      tsStatus.setMessage(e.getMessage());
    } catch (RuntimeException e) {
      if (dataRegionCreated) {
        rollbackDataRegionCreation(dataRegionId, database, e);
      }
      throw e;
    }
    return tsStatus;
  }

  private void rollbackSchemaRegionCreation(
      final SchemaRegionId schemaRegionId,
      final String database,
      final Throwable creationException) {
    try {
      SchemaRegionConsensusImpl.getInstance().deleteLocalPeer(schemaRegionId);
    } catch (final ConsensusGroupNotExistException ignored) {
      // The local peer may not have been created before the failure.
    } catch (final Exception e) {
      creationException.addSuppressed(e);
      LOGGER.error(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED, database, e.getMessage(), e);
      // The peer may still be created after an interrupted Ratis request. Keep the region while
      // consensus state is unknown so a late peer cannot outlive its local SchemaRegion.
      return;
    }
    try {
      final TSStatus rollbackStatus = deleteSchemaRegion(schemaRegionId);
      if (rollbackStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && rollbackStatus.getCode() != TSStatusCode.REGION_NOT_EXIST.getStatusCode()) {
        LOGGER.error(
            DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED,
            database,
            rollbackStatus.getMessage());
      }
    } catch (final Exception e) {
      creationException.addSuppressed(e);
      LOGGER.error(DataNodeMiscMessages.CREATE_SCHEMA_REGION_FAILED, database, e.getMessage(), e);
    } finally {
      if (schemaEngine.getSchemaRegion(schemaRegionId) == null) {
        schemaRegionLockMap.remove(schemaRegionId);
      }
    }
  }

  private void rollbackDataRegionCreation(
      final DataRegionId dataRegionId, final String database, final Throwable creationException) {
    try {
      DataRegionConsensusImpl.getInstance().deleteLocalPeer(dataRegionId);
    } catch (final ConsensusGroupNotExistException ignored) {
      // The local peer may not have been created before the failure.
    } catch (final Exception e) {
      creationException.addSuppressed(e);
      LOGGER.error(DataNodeMiscMessages.CREATE_DATA_REGION_FAILED, database, e.getMessage(), e);
      // The peer may still be created after an interrupted consensus request. Keep the region
      // while consensus state is unknown so a late peer cannot outlive its local DataRegion.
      return;
    }
    try {
      final TSStatus rollbackStatus = deleteDataRegion(dataRegionId);
      if (rollbackStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && rollbackStatus.getCode() != TSStatusCode.REGION_NOT_EXIST.getStatusCode()) {
        LOGGER.error(
            DataNodeMiscMessages.CREATE_DATA_REGION_FAILED, database, rollbackStatus.getMessage());
      }
    } catch (final Exception e) {
      creationException.addSuppressed(e);
      LOGGER.error(DataNodeMiscMessages.CREATE_DATA_REGION_FAILED, database, e.getMessage(), e);
    } finally {
      if (storageEngine.getDataRegion(dataRegionId) == null) {
        dataRegionLockMap.remove(dataRegionId);
      }
    }
  }

  public TSStatus createNewRegion(final ConsensusGroupId regionId, final String database) {
    return withRegionOperationLock(
        regionId, () -> createNewRegionWithLock(regionId, database).status());
  }

  public TSStatus createNewRegionAndCreatePeer(
      final ConsensusGroupId regionId,
      final String database,
      final Supplier<TSStatus> peerCreation) {
    return withRegionOperationLock(
        regionId,
        () -> {
          final RegionCreationResult creationResult = createNewRegionWithLock(regionId, database);
          if (creationResult.status().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return creationResult.status();
          }
          try {
            final TSStatus peerStatus = peerCreation.get();
            if (peerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
                && creationResult.created()) {
              rollbackRegionCreation(
                  regionId, database, new IllegalStateException(peerStatus.getMessage()));
            }
            return peerStatus;
          } catch (final RuntimeException e) {
            if (creationResult.created()) {
              rollbackRegionCreation(regionId, database, e);
            }
            throw e;
          }
        });
  }

  private RegionCreationResult createNewRegionWithLock(
      final ConsensusGroupId regionId, final String database) {
    final TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    boolean regionCreated = false;
    LOGGER.info(DataNodeMiscMessages.START_CREATE_NEW_REGION, regionId);
    try {
      if (regionId instanceof DataRegionId) {
        final DataRegionId dataRegionId = (DataRegionId) regionId;
        regionCreated = storageEngine.createDataRegionAndReportNew(dataRegionId, database);
        dataRegionLockMap.putIfAbsent(dataRegionId, new ReentrantReadWriteLock(false));
      } else {
        SchemaRegionId schemaRegionId = (SchemaRegionId) regionId;
        regionCreated = schemaEngine.createSchemaRegionAndReportNew(database, schemaRegionId);
        schemaRegionLockMap.putIfAbsent(schemaRegionId, new ReentrantReadWriteLock(false));
      }
    } catch (final Exception e) {
      if (regionCreated) {
        rollbackRegionCreation(regionId, database, e);
      }
      LOGGER.error(DataNodeMiscMessages.CREATE_NEW_REGION_ERROR, regionId, e);
      status.setCode(TSStatusCode.CREATE_REGION_ERROR.getStatusCode());
      status.setMessage(
          String.format(
              DataNodeMiscMessages.CREATE_NEW_REGION_ERROR_FMT, regionId, e.getMessage()));
      return new RegionCreationResult(status, false);
    }
    status.setMessage(String.format(DataNodeMiscMessages.CREATE_NEW_REGION_SUCCEED_FMT, regionId));
    LOGGER.info(DataNodeMiscMessages.SUCCEED_CREATE_NEW_REGION, regionId);
    return new RegionCreationResult(status, regionCreated);
  }

  private void rollbackRegionCreation(
      final ConsensusGroupId regionId, final String database, final Throwable creationException) {
    if (regionId instanceof DataRegionId) {
      rollbackDataRegionCreation((DataRegionId) regionId, database, creationException);
    } else {
      rollbackSchemaRegionCreation((SchemaRegionId) regionId, database, creationException);
    }
  }

  private record RegionCreationResult(TSStatus status, boolean created) {}

  public TSStatus deleteDataRegion(DataRegionId dataRegionId) {
    return withRegionOperationLock(dataRegionId, () -> deleteDataRegionWithLock(dataRegionId));
  }

  private TSStatus deleteDataRegionWithLock(final DataRegionId dataRegionId) {
    final DataRegion dataRegion = storageEngine.getDataRegion(dataRegionId);
    try {
      TSStatus status = storageEngine.deleteDataRegion(dataRegionId);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        dataRegionLockMap.remove(dataRegionId);
      }
      return status;
    } finally {
      if (dataRegion != null) {
        final String database = dataRegion.getDatabaseName();
        if (PathUtils.isTableModelDatabase(database)) {
          TableDeviceSchemaCache.getInstance().invalidate(database);
        } else {
          final TreeDeviceSchemaCacheManager cacheManager =
              TreeDeviceSchemaCacheManager.getInstance();
          cacheManager.takeWriteLock();
          try {
            cacheManager.cleanUp();
          } finally {
            cacheManager.releaseWriteLock();
          }
        }
      }
    }
  }

  public TSStatus deleteSchemaRegion(SchemaRegionId schemaRegionId) {
    return withRegionOperationLock(
        schemaRegionId, () -> deleteSchemaRegionWithLock(schemaRegionId));
  }

  private TSStatus deleteSchemaRegionWithLock(final SchemaRegionId schemaRegionId) {
    try {
      if (!schemaEngine.deleteSchemaRegion(schemaRegionId)) {
        return RpcUtils.getStatus(TSStatusCode.REGION_NOT_EXIST);
      }
      final SchemaRegionListeningQueue listener =
          PipeDataNodeAgent.runtime().schemaListenerIfPresent(schemaRegionId);
      if (listener != null) {
        listener.close();
      }
      PipeDataNodeAgent.runtime().clearSchemaRegionState(schemaRegionId);
      schemaRegionLockMap.remove(schemaRegionId);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (MetadataException e) {
      LOGGER.error(DataNodeMiscMessages.METADATA_ERROR, IoTDBConstant.GLOBAL_DB_NAME, e);
      return RpcUtils.getStatus(TSStatusCode.METADATA_ERROR, e.getMessage());
    }
  }
}
