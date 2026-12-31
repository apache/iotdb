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

package org.apache.iotdb.confignode.procedure.env;

import org.apache.iotdb.common.rpc.thrift.TConfigNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.NodeType;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.confignode.client.CnToCnNodeRequestType;
import org.apache.iotdb.confignode.client.async.CnToDnAsyncRequestType;
import org.apache.iotdb.confignode.client.async.CnToDnInternalServiceAsyncRequestManager;
import org.apache.iotdb.confignode.client.async.DataNodeTransportFailureUtils;
import org.apache.iotdb.confignode.client.async.handlers.DataNodeAsyncRequestContext;
import org.apache.iotdb.confignode.client.sync.SyncConfigNodeClientPool;
import org.apache.iotdb.confignode.consensus.request.write.confignode.RemoveConfigNodePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DeleteDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.PreDeleteDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.write.region.CreateRegionGroupsPlan;
import org.apache.iotdb.confignode.exception.AddConsensusGroupException;
import org.apache.iotdb.confignode.exception.AddPeerException;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.manager.lease.ClusterCachePropagator;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionHeartbeatSample;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;
import org.apache.iotdb.confignode.persistence.partition.PartitionInfo;
import org.apache.iotdb.confignode.persistence.schema.ClusterSchemaInfo;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.impl.schema.SchemaUtils;
import org.apache.iotdb.confignode.procedure.scheduler.LockQueue;
import org.apache.iotdb.confignode.procedure.scheduler.ProcedureScheduler;
import org.apache.iotdb.confignode.rpc.thrift.TAddConsensusGroupReq;
import org.apache.iotdb.confignode.rpc.thrift.TNodeVersionInfo;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.mpp.rpc.thrift.TActiveTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateDataRegionReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreatePipePluginInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateSchemaRegionReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TDropPipePluginInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TDropTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TInactiveTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TNotifyRegionMigrationReq;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressReq;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushMultiPipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushMultiTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushSingleConsumerGroupMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSinglePipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSingleTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSubscriptionRuntimeReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TSubscriptionRuntimeStateEntry;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class ConfigNodeProcedureEnv {

  private static final Logger LOG = LoggerFactory.getLogger(ConfigNodeProcedureEnv.class);

  private static final int RUNTIME_META_PUSH_RETRY_NUM = 1;
  private static final Consumer<Set<Integer>> NO_OP_PENDING_DATA_NODE_TRACKER = ignored -> {};

  /** Add or remove node lock. */
  private final LockQueue nodeLock = new LockQueue();

  private final ReentrantLock schedulerLock = new ReentrantLock(true);

  private final ReentrantLock submitRegionMigrateLock = new ReentrantLock(true);

  private final ConfigManager configManager;

  private final ProcedureScheduler scheduler;

  private final RegionMaintainHandler regionMaintainHandler;

  private final RemoveDataNodeHandler removeDataNodeHandler;

  private final ReentrantLock removeConfigNodeLock;

  public ConfigNodeProcedureEnv(ConfigManager configManager, ProcedureScheduler scheduler) {
    this.configManager = configManager;
    this.scheduler = scheduler;
    this.regionMaintainHandler = new RegionMaintainHandler(configManager);
    this.removeDataNodeHandler = new RemoveDataNodeHandler(configManager);
    this.removeConfigNodeLock = new ReentrantLock();
  }

  public ConfigManager getConfigManager() {
    return configManager;
  }

  /**
   * Delete ConfigNode cache, includes {@link ClusterSchemaInfo} and {@link PartitionInfo}.
   *
   * @param name database name
   * @param isGeneratedByPipe whether the deletion is triggered by pipe request
   * @return tsStatus
   */
  public TSStatus deleteDatabaseConfig(final String name, final boolean isGeneratedByPipe) {
    return getClusterSchemaManager()
        .deleteDatabase(new DeleteDatabasePlan(name), isGeneratedByPipe);
  }

  /**
   * Pre delete a database.
   *
   * @param preDeleteType execute/rollback
   * @param deleteSgName database name
   */
  public void preDeleteDatabase(
      final PreDeleteDatabasePlan.PreDeleteType preDeleteType, final String deleteSgName) {
    getPartitionManager().preDeleteDatabase(deleteSgName, preDeleteType);
  }

  public boolean invalidateCache(final String databaseName) throws IOException, TException {
    final TInvalidateCacheReq invalidateCacheReq = new TInvalidateCacheReq();
    invalidateCacheReq.setStorageGroup(true);
    invalidateCacheReq.setFullPath(databaseName);
    // The per-round cache invalidation is sent asynchronously so the lease framework can collect a
    // cluster-wide ack map and decide whether unAcked DataNodes are safely fenced.
    final ClusterCachePropagator propagator =
        new ClusterCachePropagator(SchemaUtils.filterFencedDataNode(configManager));
    if (!propagator.propagate(
        targets ->
            invalidateDatabaseCacheOnce(
                targets, invalidateCacheReq, CnToDnAsyncRequestType.INVALIDATE_PARTITION_CACHE))) {
      return false;
    }
    return propagator.propagate(
        targets ->
            invalidateDatabaseCacheOnce(
                targets, invalidateCacheReq, CnToDnAsyncRequestType.INVALIDATE_SCHEMA_CACHE));
  }

  private Map<Integer, TSStatus> invalidateDatabaseCacheOnce(
      final Map<Integer, TDataNodeLocation> targets,
      final TInvalidateCacheReq invalidateCacheReq,
      final CnToDnAsyncRequestType requestType) {
    final DataNodeAsyncRequestContext<TInvalidateCacheReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(requestType, invalidateCacheReq, targets);
    CnToDnInternalServiceAsyncRequestManager.getInstance()
        .sendAsyncRequest(
            clientHandler,
            ClusterCachePropagator.BROADCAST_RPC_RETRY,
            ClusterCachePropagator.BROADCAST_RPC_TIMEOUT_MS);
    return clientHandler.getResponseMap();
  }

  /**
   * Let the remotely new ConfigNode build the ConsensusGroup.
   *
   * <p>Actually, the parameter of this method can be empty, adding new raft peer to exist group
   * should invoke createPeer(groupId, emptyList).
   *
   * @param tConfigNodeLocation New ConfigNode's location
   */
  public void addConsensusGroup(TConfigNodeLocation tConfigNodeLocation)
      throws AddConsensusGroupException {
    List<TConfigNodeLocation> configNodeLocations =
        new ArrayList<>(configManager.getNodeManager().getRegisteredConfigNodes());
    configNodeLocations.add(tConfigNodeLocation);
    TSStatus status =
        (TSStatus)
            SyncConfigNodeClientPool.getInstance()
                .sendSyncRequestToConfigNodeWithRetry(
                    tConfigNodeLocation.getInternalEndPoint(),
                    new TAddConsensusGroupReq(configNodeLocations),
                    CnToCnNodeRequestType.ADD_CONSENSUS_GROUP);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new AddConsensusGroupException(tConfigNodeLocation);
    }
  }

  /**
   * Leader will add the new ConfigNode Peer into ConfigRegion.
   *
   * @param configNodeLocation The new ConfigNode
   * @throws AddPeerException When addPeer doesn't success
   */
  public void addConfigNodePeer(TConfigNodeLocation configNodeLocation) throws AddPeerException {
    configManager.getConsensusManager().addConfigNodePeer(configNodeLocation);
  }

  /**
   * Remove peer in Leader node.
   *
   * @param tConfigNodeLocation node is removed
   * @throws ProcedureException if failed status
   */
  public void removeConfigNodePeer(TConfigNodeLocation tConfigNodeLocation)
      throws ProcedureException {
    removeConfigNodeLock.lock();
    TSStatus tsStatus;
    try {
      // Execute removePeer
      if (getConsensusManager().removeConfigNodePeer(tConfigNodeLocation)) {
        tsStatus = getConsensusManager().write(new RemoveConfigNodePlan(tConfigNodeLocation));
      } else {
        tsStatus =
            new TSStatus(TSStatusCode.REMOVE_CONFIGNODE_ERROR.getStatusCode())
                .setMessage(
                    ProcedureMessages
                        .MESSAGE_REMOVE_CONFIGNODE_FAILED_BECAUSE_UPDATE_CONSENSUSGROUP_PEER_INFORMATION_FAILED_FCE5302B);
      }
    } catch (ConsensusException e) {
      LOG.warn(ProcedureMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      tsStatus = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      tsStatus.setMessage(e.getMessage());
    }
    try {
      if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new ProcedureException(tsStatus.getMessage());
      }
    } finally {
      removeConfigNodeLock.unlock();
    }
  }

  /**
   * Remove Consensus Group in removed node.
   *
   * @param removedConfigNode config node location
   * @throws ProcedureException if failed status
   */
  public void deleteConfigNodePeer(TConfigNodeLocation removedConfigNode)
      throws ProcedureException {
    TSStatus tsStatus =
        (TSStatus)
            SyncConfigNodeClientPool.getInstance()
                .sendSyncRequestToConfigNodeWithRetry(
                    removedConfigNode.getInternalEndPoint(),
                    removedConfigNode,
                    CnToCnNodeRequestType.DELETE_CONFIG_NODE_PEER);
    if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new ProcedureException(tsStatus.getMessage());
    }
  }

  /**
   * Stop ConfigNode and remove heartbeatCache.
   *
   * @param tConfigNodeLocation config node location
   * @throws ProcedureException if failed status
   */
  public void stopAndClearConfigNode(TConfigNodeLocation tConfigNodeLocation)
      throws ProcedureException {
    TSStatus tsStatus =
        (TSStatus)
            SyncConfigNodeClientPool.getInstance()
                .sendSyncRequestToConfigNodeWithRetry(
                    tConfigNodeLocation.getInternalEndPoint(),
                    tConfigNodeLocation,
                    CnToCnNodeRequestType.STOP_AND_CLEAR_CONFIG_NODE);

    if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new ProcedureException(tsStatus.getMessage());
    }

    getLoadManager().removeNodeCache(tConfigNodeLocation.getConfigNodeId());
  }

  /**
   * Leader will record the new ConfigNode's information.
   *
   * @param configNodeLocation The new ConfigNode
   * @param versionInfo The new ConfigNode's versionInfo
   */
  public void applyConfigNode(
      TConfigNodeLocation configNodeLocation, TNodeVersionInfo versionInfo) {
    configManager.getNodeManager().applyConfigNode(configNodeLocation, versionInfo);
  }

  /**
   * Leader will notify the new ConfigNode that registration success.
   *
   * @param configNodeLocation The new ConfigNode
   */
  public void notifyRegisterSuccess(TConfigNodeLocation configNodeLocation) {
    SyncConfigNodeClientPool.getInstance()
        .sendSyncRequestToConfigNodeWithRetry(
            configNodeLocation.getInternalEndPoint(),
            null,
            CnToCnNodeRequestType.NOTIFY_REGISTER_SUCCESS);
  }

  /**
   * Create a new ConfigNodeHeartbeatCache
   *
   * @param nodeId the index of the new ConfigNode
   */
  public void createConfigNodeHeartbeatCache(int nodeId) {
    getLoadManager().getLoadCache().createNodeHeartbeatCache(NodeType.ConfigNode, nodeId);
    // TODO: invoke a force heartbeat to update new ConfigNode's status immediately
  }

  /**
   * Do region creations and broadcast the {@link CreateRegionGroupsPlan}.
   *
   * @return Those RegionReplicas that failed to create
   */
  public Map<TConsensusGroupId, TRegionReplicaSet> doRegionCreation(
      final TConsensusGroupType consensusGroupType,
      final CreateRegionGroupsPlan createRegionGroupsPlan) {

    // Prepare clientHandler
    DataNodeAsyncRequestContext<?, TSStatus> clientHandler;
    switch (consensusGroupType) {
      case SchemaRegion:
        clientHandler = getCreateSchemaRegionClientHandler(createRegionGroupsPlan);
        break;
      case DataRegion:
      default:
        clientHandler = getCreateDataRegionClientHandler(createRegionGroupsPlan);
        break;
    }
    if (clientHandler.getRequestIndices().isEmpty()) {
      return new HashMap<>();
    }

    // Send CreateRegion requests to DataNodes
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);

    // Filter RegionGroups that weren't created successfully
    int requestId = 0;
    Map<Integer, TSStatus> responseMap = clientHandler.getResponseMap();
    Map<TConsensusGroupId, TRegionReplicaSet> failedRegions = new HashMap<>();
    for (List<TRegionReplicaSet> regionReplicaSets :
        createRegionGroupsPlan.getRegionGroupMap().values()) {
      for (final TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        for (final TDataNodeLocation dataNodeLocation : regionReplicaSet.getDataNodeLocations()) {
          if (responseMap.get(requestId).getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            failedRegions
                .computeIfAbsent(
                    regionReplicaSet.getRegionId(),
                    empty -> new TRegionReplicaSet().setRegionId(regionReplicaSet.getRegionId()))
                .addToDataNodeLocations(dataNodeLocation);
          }
          requestId += 1;
        }
      }
    }
    return failedRegions;
  }

  private DataNodeAsyncRequestContext<TCreateSchemaRegionReq, TSStatus>
      getCreateSchemaRegionClientHandler(CreateRegionGroupsPlan createRegionGroupsPlan) {
    DataNodeAsyncRequestContext<TCreateSchemaRegionReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(CnToDnAsyncRequestType.CREATE_SCHEMA_REGION);

    int requestId = 0;
    for (Map.Entry<String, List<TRegionReplicaSet>> databaseRegionsEntry :
        createRegionGroupsPlan.getRegionGroupMap().entrySet()) {
      String database = databaseRegionsEntry.getKey();
      List<TRegionReplicaSet> regionReplicaSets = databaseRegionsEntry.getValue();
      for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        for (TDataNodeLocation dataNodeLocation : regionReplicaSet.getDataNodeLocations()) {
          clientHandler.putRequest(requestId, genCreateSchemaRegionReq(database, regionReplicaSet));
          clientHandler.putNodeLocation(requestId, dataNodeLocation);
          requestId += 1;
        }
      }
    }

    return clientHandler;
  }

  private DataNodeAsyncRequestContext<TCreateDataRegionReq, TSStatus>
      getCreateDataRegionClientHandler(CreateRegionGroupsPlan createRegionGroupsPlan) {
    DataNodeAsyncRequestContext<TCreateDataRegionReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(CnToDnAsyncRequestType.CREATE_DATA_REGION);

    int requestId = 0;
    for (Map.Entry<String, List<TRegionReplicaSet>> databaseRegionsEntry :
        createRegionGroupsPlan.getRegionGroupMap().entrySet()) {
      String database = databaseRegionsEntry.getKey();
      List<TRegionReplicaSet> regionReplicaSets = databaseRegionsEntry.getValue();
      for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        for (TDataNodeLocation dataNodeLocation : regionReplicaSet.getDataNodeLocations()) {
          clientHandler.putRequest(requestId, genCreateDataRegionReq(database, regionReplicaSet));
          clientHandler.putNodeLocation(requestId, dataNodeLocation);
          requestId += 1;
        }
      }
    }

    return clientHandler;
  }

  private TCreateSchemaRegionReq genCreateSchemaRegionReq(
      String database, TRegionReplicaSet regionReplicaSet) {
    TCreateSchemaRegionReq req = new TCreateSchemaRegionReq();
    req.setStorageGroup(database);
    req.setRegionReplicaSet(regionReplicaSet);
    return req;
  }

  private TCreateDataRegionReq genCreateDataRegionReq(
      String database, TRegionReplicaSet regionReplicaSet) {
    TCreateDataRegionReq req = new TCreateDataRegionReq();
    req.setStorageGroup(database);
    req.setRegionReplicaSet(regionReplicaSet);
    return req;
  }

  public List<TSStatus> notifyRegionMigrationToAllDataNodes(
      TConsensusGroupId consensusGroupId, boolean isStart) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TNotifyRegionMigrationReq request =
        new TNotifyRegionMigrationReq(
            configManager
                .getConsensusManager()
                .getConsensusImpl()
                .getLogicalClock(ConfigNodeInfo.CONFIG_REGION_ID),
            System.nanoTime(),
            configManager.getProcedureManager().getRegionOperationConsensusIds());
    request.setRegionId(consensusGroupId);
    request.setIsStart(isStart);

    final DataNodeAsyncRequestContext<TNotifyRegionMigrationReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.NOTIFY_REGION_MIGRATION, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public TSStatus persistRegionGroup(CreateRegionGroupsPlan createRegionGroupsPlan) {
    // Persist the allocation result
    try {
      return getConsensusManager().write(createRegionGroupsPlan);
    } catch (ConsensusException e) {
      LOG.warn(ProcedureMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      return new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ProcedureMessages
                      .MESSAGE_FAILED_TO_PERSIST_REGIONGROUP_ALLOCATION_IN_THE_CONSENSUS_LAYER_ARG_E9C4A532,
                  Objects.toString(e.getMessage())));
    }
  }

  /**
   * Force activating RegionGroup by setting status to Running, therefore the ConfigNode-leader can
   * select leader for it and use it to allocate new Partitions
   *
   * @param activateRegionGroupMap Map<Database, Map<RegionGroupId, Map<DataNodeId, activate
   *     heartbeat sample>>>
   */
  public void activateRegionGroup(
      Map<String, Map<TConsensusGroupId, Map<Integer, RegionHeartbeatSample>>>
          activateRegionGroupMap) {
    // Create RegionGroup heartbeat Caches
    activateRegionGroupMap.forEach(
        (database, regionGroupSampleMap) ->
            regionGroupSampleMap.forEach(
                (regionGroupId, regionSampleMap) ->
                    getLoadManager()
                        .getLoadCache()
                        .createRegionGroupHeartbeatCache(
                            database, regionGroupId, regionSampleMap.keySet())));
    // Force update first heartbeat samples
    getLoadManager()
        .forceUpdateRegionGroupCache(
            activateRegionGroupMap.values().stream()
                .flatMap(innerMap -> innerMap.entrySet().stream())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (a, b) -> b)));
    // Wait for leader and priority redistribution
    getLoadManager()
        .waitForRegionGroupReady(
            activateRegionGroupMap.values().stream()
                .flatMap(innterMap -> innterMap.keySet().stream())
                .collect(Collectors.toList()));
  }

  public List<TRegionReplicaSet> getAllReplicaSets(String database) {
    return getPartitionManager().getAllReplicaSets(database);
  }

  public List<TSStatus> createTriggerOnDataNodes(
      TriggerInformation triggerInformation, Binary jarFile) throws IOException {
    NodeManager nodeManager = configManager.getNodeManager();
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        nodeManager.getRegisteredDataNodeLocations();
    final TCreateTriggerInstanceReq request =
        new TCreateTriggerInstanceReq(triggerInformation.serialize());
    if (jarFile != null) {
      request.setJarFile(ByteBuffer.wrap(jarFile.getValues()));
    }

    DataNodeAsyncRequestContext<TCreateTriggerInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.CREATE_TRIGGER_INSTANCE, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public List<TSStatus> dropTriggerOnDataNodes(String triggerName, boolean needToDeleteJarFile) {
    NodeManager nodeManager = configManager.getNodeManager();
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        nodeManager.getRegisteredDataNodeLocations();
    final TDropTriggerInstanceReq request =
        new TDropTriggerInstanceReq(triggerName, needToDeleteJarFile);

    DataNodeAsyncRequestContext<TDropTriggerInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.DROP_TRIGGER_INSTANCE, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public List<TSStatus> activeTriggerOnDataNodes(String triggerName) {
    NodeManager nodeManager = configManager.getNodeManager();
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        nodeManager.getRegisteredDataNodeLocations();
    final TActiveTriggerInstanceReq request = new TActiveTriggerInstanceReq(triggerName);

    DataNodeAsyncRequestContext<TActiveTriggerInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.ACTIVE_TRIGGER_INSTANCE, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public List<TSStatus> inactiveTriggerOnDataNodes(String triggerName) {
    NodeManager nodeManager = configManager.getNodeManager();
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        nodeManager.getRegisteredDataNodeLocations();
    final TInactiveTriggerInstanceReq request = new TInactiveTriggerInstanceReq(triggerName);

    DataNodeAsyncRequestContext<TInactiveTriggerInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.INACTIVE_TRIGGER_INSTANCE, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public List<TSStatus> createPipePluginOnDataNodes(PipePluginMeta pipePluginMeta, byte[] jarFile)
      throws IOException {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TCreatePipePluginInstanceReq request =
        new TCreatePipePluginInstanceReq(pipePluginMeta.serialize(), ByteBuffer.wrap(jarFile));

    final DataNodeAsyncRequestContext<TCreatePipePluginInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.CREATE_PIPE_PLUGIN, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public List<TSStatus> dropPipePluginOnDataNodes(
      String pipePluginName, boolean needToDeleteJarFile) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TDropPipePluginInstanceReq request =
        new TDropPipePluginInstanceReq(pipePluginName, needToDeleteJarFile);

    DataNodeAsyncRequestContext<TDropPipePluginInstanceReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.DROP_PIPE_PLUGIN, request, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    return clientHandler.getResponseList();
  }

  public Map<Integer, TPushPipeMetaResp> pushAllPipeMetaToDataNodes(
      List<ByteBuffer> pipeMetaBinaryList) {
    return pushAllPipeMetaToDataNodes(pipeMetaBinaryList, NO_OP_PENDING_DATA_NODE_TRACKER);
  }

  public Map<Integer, TPushPipeMetaResp> pushAllPipeMetaToDataNodes(
      List<ByteBuffer> pipeMetaBinaryList, final Consumer<Set<Integer>> pendingDataNodeTracker) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushPipeMetaReq request = new TPushPipeMetaReq().setPipeMetas(pipeMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushPipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_ALL_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredPipeMetadataRequestTimeoutInMs();
    return sendPipeMetaRequest(clientHandler, timeoutInMs, false, pendingDataNodeTracker);
  }

  public Map<Integer, TPushPipeMetaResp> pushAllPipeMetaToDataNodesBestEffort(
      List<ByteBuffer> pipeMetaBinaryList) {
    return pushAllPipeMetaToDataNodesBestEffort(
        pipeMetaBinaryList, NO_OP_PENDING_DATA_NODE_TRACKER);
  }

  public Map<Integer, TPushPipeMetaResp> pushAllPipeMetaToDataNodesBestEffort(
      List<ByteBuffer> pipeMetaBinaryList, final Consumer<Set<Integer>> pendingDataNodeTracker) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushPipeMetaReq request = new TPushPipeMetaReq().setPipeMetas(pipeMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushPipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_ALL_META, request, dataNodeLocationMap);
    return sendPipeMetaRequest(
        clientHandler, getRuntimeMetaPushTimeoutInMs(), true, pendingDataNodeTracker);
  }

  public Map<Integer, TPushPipeMetaResp> pushSinglePipeMetaToDataNodes(ByteBuffer pipeMetaBinary) {
    return pushSinglePipeMetaToDataNodes(pipeMetaBinary, NO_OP_PENDING_DATA_NODE_TRACKER);
  }

  public Map<Integer, TPushPipeMetaResp> pushSinglePipeMetaToDataNodes(
      ByteBuffer pipeMetaBinary, final Consumer<Set<Integer>> pendingDataNodeTracker) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSinglePipeMetaReq request = new TPushSinglePipeMetaReq().setPipeMeta(pipeMetaBinary);

    final DataNodeAsyncRequestContext<TPushSinglePipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_SINGLE_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredPipeMetadataRequestTimeoutInMs();
    return sendPipeMetaRequest(clientHandler, timeoutInMs, false, pendingDataNodeTracker);
  }

  public Map<Integer, TPushPipeMetaResp> dropSinglePipeOnDataNodes(String pipeNameToDrop) {
    return dropSinglePipeOnDataNodes(pipeNameToDrop, NO_OP_PENDING_DATA_NODE_TRACKER);
  }

  public Map<Integer, TPushPipeMetaResp> dropSinglePipeOnDataNodes(
      String pipeNameToDrop, final Consumer<Set<Integer>> pendingDataNodeTracker) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSinglePipeMetaReq request =
        new TPushSinglePipeMetaReq().setPipeNameToDrop(pipeNameToDrop);

    final DataNodeAsyncRequestContext<TPushSinglePipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_SINGLE_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredPipeMetadataRequestTimeoutInMs();
    return sendPipeMetaRequest(clientHandler, timeoutInMs, false, pendingDataNodeTracker);
  }

  public Map<Integer, TPushPipeMetaResp> pushMultiPipeMetaToDataNodes(
      List<ByteBuffer> pipeMetaBinaryList) {
    return pushMultiPipeMetaToDataNodes(pipeMetaBinaryList, NO_OP_PENDING_DATA_NODE_TRACKER);
  }

  public Map<Integer, TPushPipeMetaResp> pushMultiPipeMetaToDataNodes(
      List<ByteBuffer> pipeMetaBinaryList, final Consumer<Set<Integer>> pendingDataNodeTracker) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushMultiPipeMetaReq request =
        new TPushMultiPipeMetaReq().setPipeMetas(pipeMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushMultiPipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_MULTI_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredPipeMetadataRequestTimeoutInMs();
    return sendPipeMetaRequest(clientHandler, timeoutInMs, false, pendingDataNodeTracker);
  }

  public Map<Integer, TPushPipeMetaResp> dropMultiPipeOnDataNodes(List<String> pipeNamesToDrop) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushMultiPipeMetaReq request =
        new TPushMultiPipeMetaReq().setPipeNamesToDrop(pipeNamesToDrop);

    final DataNodeAsyncRequestContext<TPushMultiPipeMetaReq, TPushPipeMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_PUSH_MULTI_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredPipeMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingPipePushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushTopicMetaResp> pushAllTopicMetaToDataNodes(
      List<ByteBuffer> topicMetaBinaryList) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushTopicMetaReq request = new TPushTopicMetaReq().setTopicMetas(topicMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_ALL_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushTopicMetaResp> pushAllTopicMetaToDataNodesBestEffort(
      List<ByteBuffer> topicMetaBinaryList) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushTopicMetaReq request = new TPushTopicMetaReq().setTopicMetas(topicMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_ALL_META, request, dataNodeLocationMap);
    final long timeoutInMs = sendBestEffortRuntimeMetaRequest(clientHandler);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public List<TSStatus> pushSingleTopicOnDataNode(ByteBuffer topicMeta) {
    return pushSingleTopicMetaRequest(topicMeta).getResponseList().stream()
        .map(TPushTopicMetaResp::getStatus)
        .collect(Collectors.toList());
  }

  public Map<Integer, TPushTopicMetaResp> pushSingleTopicMetaToDataNodes(ByteBuffer topicMeta) {
    return pushSingleTopicMetaRequest(topicMeta).getResponseMap();
  }

  private DataNodeAsyncRequestContext<TPushSingleTopicMetaReq, TPushTopicMetaResp>
      pushSingleTopicMetaRequest(ByteBuffer topicMeta) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSingleTopicMetaReq request = new TPushSingleTopicMetaReq().setTopicMeta(topicMeta);

    final DataNodeAsyncRequestContext<TPushSingleTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_SINGLE_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler;
  }

  public List<TSStatus> dropSingleTopicOnDataNode(String topicNameToDrop) {
    return dropSingleTopicMetaRequest(topicNameToDrop, null).getResponseList().stream()
        .map(TPushTopicMetaResp::getStatus)
        .collect(Collectors.toList());
  }

  public List<TSStatus> dropSingleTopicOnDataNode(String topicNameToDrop, boolean isTableModel) {
    return dropSingleTopicMetaRequest(topicNameToDrop, isTableModel).getResponseList().stream()
        .map(TPushTopicMetaResp::getStatus)
        .collect(Collectors.toList());
  }

  public Map<Integer, TPushTopicMetaResp> dropSingleTopicMetaFromDataNodes(String topicNameToDrop) {
    return dropSingleTopicMetaRequest(topicNameToDrop, null).getResponseMap();
  }

  public Map<Integer, TPushTopicMetaResp> dropSingleTopicMetaFromDataNodes(
      String topicNameToDrop, boolean isTableModel) {
    return dropSingleTopicMetaRequest(topicNameToDrop, Boolean.valueOf(isTableModel))
        .getResponseMap();
  }

  private DataNodeAsyncRequestContext<TPushSingleTopicMetaReq, TPushTopicMetaResp>
      dropSingleTopicMetaRequest(String topicNameToDrop, Boolean isTableModel) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSingleTopicMetaReq request =
        new TPushSingleTopicMetaReq().setTopicNameToDrop(topicNameToDrop);
    if (Objects.nonNull(isTableModel)) {
      request.setIsTableModel(isTableModel);
    }

    final DataNodeAsyncRequestContext<TPushSingleTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_SINGLE_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler;
  }

  public Map<Integer, TPushTopicMetaResp> pushMultiTopicMetaToDataNodes(
      List<ByteBuffer> topicMetaBinaryList) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushMultiTopicMetaReq request =
        new TPushMultiTopicMetaReq().setTopicMetas(topicMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushMultiTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_MULTI_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushTopicMetaResp> dropMultiTopicOnDataNodes(List<String> topicNamesToDrop) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushMultiTopicMetaReq request =
        new TPushMultiTopicMetaReq().setTopicNamesToDrop(topicNamesToDrop);

    final DataNodeAsyncRequestContext<TPushMultiTopicMetaReq, TPushTopicMetaResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.TOPIC_PUSH_MULTI_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingTopicPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushConsumerGroupMetaResp> pushAllConsumerGroupMetaToDataNodes(
      List<ByteBuffer> consumerGroupMetaBinaryList) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushConsumerGroupMetaReq request =
        new TPushConsumerGroupMetaReq().setConsumerGroupMetas(consumerGroupMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushConsumerGroupMetaReq, TPushConsumerGroupMetaResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.CONSUMER_GROUP_PUSH_ALL_META, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingConsumerGroupPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushConsumerGroupMetaResp> pushAllConsumerGroupMetaToDataNodesBestEffort(
      List<ByteBuffer> consumerGroupMetaBinaryList) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushConsumerGroupMetaReq request =
        new TPushConsumerGroupMetaReq().setConsumerGroupMetas(consumerGroupMetaBinaryList);

    final DataNodeAsyncRequestContext<TPushConsumerGroupMetaReq, TPushConsumerGroupMetaResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.CONSUMER_GROUP_PUSH_ALL_META, request, dataNodeLocationMap);
    final long timeoutInMs = sendBestEffortRuntimeMetaRequest(clientHandler);
    fillMissingConsumerGroupPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPushConsumerGroupMetaResp> pushSingleConsumerGroupOnDataNode(
      ByteBuffer consumerGroupMeta) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSingleConsumerGroupMetaReq request =
        new TPushSingleConsumerGroupMetaReq().setConsumerGroupMeta(consumerGroupMeta);

    final DataNodeAsyncRequestContext<TPushSingleConsumerGroupMetaReq, TPushConsumerGroupMetaResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.CONSUMER_GROUP_PUSH_SINGLE_META,
                request,
                dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingConsumerGroupPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public List<TSStatus> dropSingleConsumerGroupOnDataNode(String consumerGroupNameToDrop) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPushSingleConsumerGroupMetaReq request =
        new TPushSingleConsumerGroupMetaReq().setConsumerGroupNameToDrop(consumerGroupNameToDrop);

    final DataNodeAsyncRequestContext<TPushSingleConsumerGroupMetaReq, TPushConsumerGroupMetaResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.CONSUMER_GROUP_PUSH_SINGLE_META,
                request,
                dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingConsumerGroupPushMetaResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseList().stream()
        .map(TPushConsumerGroupMetaResp::getStatus)
        .collect(Collectors.toList());
  }

  public Map<Integer, TPullCommitProgressResp> pullCommitProgressFromDataNodes() {
    return pullCommitProgressFromDataNodes(new TPullCommitProgressReq());
  }

  public Map<Integer, TPullCommitProgressResp> pullCommitProgressFromDataNodes(
      final TPullCommitProgressReq request) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();

    final DataNodeAsyncRequestContext<TPullCommitProgressReq, TPullCommitProgressResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.PULL_COMMIT_PROGRESS, request, dataNodeLocationMap);
    final long timeoutInMs = getRequiredSubscriptionMetadataRequestTimeoutInMs();
    sendRequiredMetadataRequest(clientHandler, timeoutInMs);
    fillMissingPullCommitProgressResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TPullCommitProgressResp> pullCommitProgressFromDataNodesBestEffort() {
    return pullCommitProgressFromDataNodesBestEffort(false);
  }

  public Map<Integer, TPullCommitProgressResp> pullCommitProgressFromDataNodesBestEffort(
      final boolean includeConsensusQueueReadiness) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final TPullCommitProgressReq request =
        new TPullCommitProgressReq()
            .setIncludeConsensusQueueReadiness(includeConsensusQueueReadiness);

    final DataNodeAsyncRequestContext<TPullCommitProgressReq, TPullCommitProgressResp>
        clientHandler =
            new DataNodeAsyncRequestContext<>(
                CnToDnAsyncRequestType.PULL_COMMIT_PROGRESS, request, dataNodeLocationMap);
    final long timeoutInMs = sendBestEffortRuntimeMetaRequest(clientHandler);
    fillMissingPullCommitProgressResponses(clientHandler, timeoutInMs);
    return clientHandler.getResponseMap();
  }

  /**
   * Collect the current pipe metadata from the specified DataNodes before a metadata-changing
   * procedure. The caller can use the returned task progress to avoid basing a replacement pipe on
   * a stale ConfigNode heartbeat.
   *
   * <p>This is deliberately best effort. A DataNode that is unavailable cannot contribute a newer
   * checkpoint, but the alter procedure can still use the checkpoint already stored by ConfigNode.
   */
  public Map<Integer, TPipeHeartbeatResp> collectPipeMetaFromDataNodes(
      final Set<Integer> dataNodeIds) {
    if (dataNodeIds.isEmpty()) {
      return Collections.emptyMap();
    }

    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations().entrySet().stream()
            .filter(entry -> dataNodeIds.contains(entry.getKey()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    if (dataNodeLocationMap.isEmpty()) {
      return Collections.emptyMap();
    }

    final DataNodeAsyncRequestContext<TPipeHeartbeatReq, TPipeHeartbeatResp> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.PIPE_HEARTBEAT,
            new TPipeHeartbeatReq(System.currentTimeMillis()),
            dataNodeLocationMap);
    sendRuntimeMetaRequest(clientHandler, true, getRuntimeMetaPushTimeoutInMs());
    return clientHandler.getResponseMap();
  }

  public Map<Integer, TSStatus> pushSubscriptionRuntimeStatesToDataNodes(
      final Map<TConsensusGroupId, Pair<Integer, Integer>> regionGroupToOldAndNewLeaderPairMap,
      final long runtimeVersion) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();
    final Map<TConsensusGroupId, TRegionReplicaSet> dataRegionReplicaSetMap =
        getPartitionManager().getAllReplicaSetsMap(TConsensusGroupType.DataRegion);
    final Set<Integer> readableDataNodeIds =
        getLoadManager().filterDataNodeThroughStatus(NodeStatus::isReadable).stream()
            .collect(Collectors.toSet());
    final DataNodeAsyncRequestContext<TPushSubscriptionRuntimeReq, TSStatus>
        readableDataNodeClientHandler =
            new DataNodeAsyncRequestContext<>(CnToDnAsyncRequestType.SUBSCRIPTION_PUSH_RUNTIME);
    final DataNodeAsyncRequestContext<TPushSubscriptionRuntimeReq, TSStatus>
        unreadableDataNodeClientHandler =
            new DataNodeAsyncRequestContext<>(CnToDnAsyncRequestType.SUBSCRIPTION_PUSH_RUNTIME);

    dataNodeLocationMap.forEach(
        (dataNodeId, dataNodeLocation) -> {
          final List<TSubscriptionRuntimeStateEntry> runtimeStates = new ArrayList<>();
          regionGroupToOldAndNewLeaderPairMap.forEach(
              (regionId, leaderPair) -> {
                final int oldLeaderNodeId = leaderPair.getLeft();
                final int preferredWriterNodeId = leaderPair.getRight();
                final LinkedHashSet<Integer> activeWriterNodeIds = new LinkedHashSet<>();
                final TRegionReplicaSet replicaSet = dataRegionReplicaSetMap.get(regionId);
                if (replicaSet != null) {
                  replicaSet.getDataNodeLocations().stream()
                      .map(TDataNodeLocation::getDataNodeId)
                      .filter(readableDataNodeIds::contains)
                      .forEach(activeWriterNodeIds::add);
                }
                if (activeWriterNodeIds.isEmpty()) {
                  if (isRuntimeActiveWriterNode(preferredWriterNodeId)) {
                    activeWriterNodeIds.add(preferredWriterNodeId);
                  }
                  if (oldLeaderNodeId != preferredWriterNodeId
                      && isRuntimeActiveWriterNode(oldLeaderNodeId)) {
                    activeWriterNodeIds.add(oldLeaderNodeId);
                  }
                }
                runtimeStates.add(
                    new TSubscriptionRuntimeStateEntry(
                        regionId,
                        runtimeVersion,
                        preferredWriterNodeId,
                        preferredWriterNodeId == dataNodeId,
                        new ArrayList<>(activeWriterNodeIds)));
              });
          final DataNodeAsyncRequestContext<TPushSubscriptionRuntimeReq, TSStatus> clientHandler =
              readableDataNodeIds.contains(dataNodeId)
                  ? readableDataNodeClientHandler
                  : unreadableDataNodeClientHandler;
          clientHandler.putNodeLocation(dataNodeId, dataNodeLocation);
          clientHandler.putRequest(
              dataNodeId, new TPushSubscriptionRuntimeReq().setRuntimeStates(runtimeStates));
        });

    final long readableTimeoutInMs = sendRequiredRuntimeMetaRequest(readableDataNodeClientHandler);
    fillMissingSubscriptionRuntimeResponses(readableDataNodeClientHandler, readableTimeoutInMs);
    final long unreadableTimeoutInMs =
        sendBestEffortRuntimeMetaRequest(unreadableDataNodeClientHandler);
    fillMissingSubscriptionRuntimeResponses(unreadableDataNodeClientHandler, unreadableTimeoutInMs);

    final Map<Integer, TSStatus> responseMap =
        new HashMap<>(readableDataNodeClientHandler.getResponseMap());
    responseMap.putAll(unreadableDataNodeClientHandler.getResponseMap());
    return responseMap;
  }

  boolean isRuntimeActiveWriterNode(final int dataNodeId) {
    final NodeStatus nodeStatus = getLoadManager().getNodeStatus(dataNodeId);
    return dataNodeId >= 0 && !nodeStatus.mayBeOffline();
  }

  private static Map<Integer, TPushPipeMetaResp> sendPipeMetaRequest(
      final DataNodeAsyncRequestContext<?, TPushPipeMetaResp> clientHandler,
      final long timeoutInMs,
      final boolean keepSilent,
      final Consumer<Set<Integer>> pendingDataNodeTracker) {
    pendingDataNodeTracker.accept(
        Collections.unmodifiableSet(clientHandler.getNodeLocationMap().keySet()));
    try {
      sendRuntimeMetaRequest(clientHandler, keepSilent, timeoutInMs);
      fillMissingPipePushMetaResponses(clientHandler, timeoutInMs);
      return clientHandler.getResponseMap();
    } finally {
      pendingDataNodeTracker.accept(Collections.emptySet());
    }
  }

  private static long sendBestEffortRuntimeMetaRequest(
      final DataNodeAsyncRequestContext<?, ?> clientHandler) {
    final long timeoutInMs = getRuntimeMetaPushTimeoutInMs();
    sendRuntimeMetaRequest(clientHandler, true, timeoutInMs);
    return timeoutInMs;
  }

  private static long sendRequiredRuntimeMetaRequest(
      final DataNodeAsyncRequestContext<?, ?> clientHandler) {
    final long timeoutInMs = getRuntimeMetaPushTimeoutInMs();
    sendRuntimeMetaRequest(clientHandler, false, timeoutInMs);
    return timeoutInMs;
  }

  private static void sendRequiredMetadataRequest(
      final DataNodeAsyncRequestContext<?, ?> clientHandler, final long timeoutInMs) {
    sendRuntimeMetaRequest(clientHandler, false, timeoutInMs);
  }

  private static void sendRuntimeMetaRequest(
      final DataNodeAsyncRequestContext<?, ?> clientHandler, final boolean keepSilent) {
    sendRuntimeMetaRequest(clientHandler, keepSilent, getRuntimeMetaPushTimeoutInMs());
  }

  private static void sendRuntimeMetaRequest(
      final DataNodeAsyncRequestContext<?, ?> clientHandler,
      final boolean keepSilent,
      final long timeoutInMs) {
    CnToDnInternalServiceAsyncRequestManager.getInstance()
        .sendAsyncRequest(clientHandler, RUNTIME_META_PUSH_RETRY_NUM, timeoutInMs, keepSilent);
  }

  private static void fillMissingPipePushMetaResponses(
      final DataNodeAsyncRequestContext<?, TPushPipeMetaResp> clientHandler,
      final long timeoutInMs) {
    clientHandler
        .getRequestIndices()
        .forEach(
            dataNodeId ->
                clientHandler
                    .getResponseMap()
                    .putIfAbsent(
                        dataNodeId,
                        new TPushPipeMetaResp(
                            DataNodeTransportFailureUtils.markTransportFailure(
                                createMetadataTimeoutStatus(
                                    clientHandler.getRequestType(),
                                    dataNodeId,
                                    TSStatusCode.PIPE_PUSH_META_ERROR,
                                    timeoutInMs)))));
  }

  private static void fillMissingTopicPushMetaResponses(
      final DataNodeAsyncRequestContext<?, TPushTopicMetaResp> clientHandler,
      final long timeoutInMs) {
    clientHandler
        .getRequestIndices()
        .forEach(
            dataNodeId ->
                clientHandler
                    .getResponseMap()
                    .putIfAbsent(
                        dataNodeId,
                        new TPushTopicMetaResp(
                            DataNodeTransportFailureUtils.markTransportFailure(
                                createMetadataTimeoutStatus(
                                    clientHandler.getRequestType(),
                                    dataNodeId,
                                    TSStatusCode.TOPIC_PUSH_META_ERROR,
                                    timeoutInMs)))));
  }

  private static void fillMissingConsumerGroupPushMetaResponses(
      final DataNodeAsyncRequestContext<?, TPushConsumerGroupMetaResp> clientHandler,
      final long timeoutInMs) {
    clientHandler
        .getRequestIndices()
        .forEach(
            dataNodeId ->
                clientHandler
                    .getResponseMap()
                    .putIfAbsent(
                        dataNodeId,
                        new TPushConsumerGroupMetaResp(
                            DataNodeTransportFailureUtils.markTransportFailure(
                                createMetadataTimeoutStatus(
                                    clientHandler.getRequestType(),
                                    dataNodeId,
                                    TSStatusCode.CONSUMER_PUSH_META_ERROR,
                                    timeoutInMs)))));
  }

  private static void fillMissingPullCommitProgressResponses(
      final DataNodeAsyncRequestContext<?, TPullCommitProgressResp> clientHandler,
      final long timeoutInMs) {
    clientHandler
        .getRequestIndices()
        .forEach(
            dataNodeId ->
                clientHandler
                    .getResponseMap()
                    .putIfAbsent(
                        dataNodeId,
                        new TPullCommitProgressResp(
                            DataNodeTransportFailureUtils.markTransportFailure(
                                createMetadataTimeoutStatus(
                                    clientHandler.getRequestType(),
                                    dataNodeId,
                                    TSStatusCode.EXECUTE_STATEMENT_ERROR,
                                    timeoutInMs)))));
  }

  private static void fillMissingSubscriptionRuntimeResponses(
      final DataNodeAsyncRequestContext<?, TSStatus> clientHandler, final long timeoutInMs) {
    clientHandler
        .getRequestIndices()
        .forEach(
            dataNodeId ->
                clientHandler
                    .getResponseMap()
                    .putIfAbsent(
                        dataNodeId,
                        createMetadataTimeoutStatus(
                            clientHandler.getRequestType(),
                            dataNodeId,
                            TSStatusCode.EXECUTE_STATEMENT_ERROR,
                            timeoutInMs)));
  }

  private static TSStatus createMetadataTimeoutStatus(
      final CnToDnAsyncRequestType requestType,
      final int dataNodeId,
      final TSStatusCode statusCode,
      final long timeoutInMs) {
    return new TSStatus(statusCode.getStatusCode())
        .setMessage(
            String.format(
                ProcedureMessages
                    .MESSAGE_FAILED_TO_ARG_ON_DATANODE_ARG_BEFORE_METADATA_REQUEST_TIMEOUT_ARG_MS_88BC27CA,
                requestType,
                dataNodeId,
                timeoutInMs));
  }

  private static long getRuntimeMetaPushTimeoutInMs() {
    return TimeUnit.SECONDS.toMillis(
            PipeConfig.getInstance().getPipeHeartbeatIntervalSecondsForCollectingPipeMeta())
        * 2
        / 3;
  }

  private static long getRequiredPipeMetadataRequestTimeoutInMs() {
    return TimeUnit.MINUTES.toMillis(
            PipeConfig.getInstance().getPipeMetaSyncerSyncIntervalMinutes())
        * 2
        / 3;
  }

  private static long getRequiredSubscriptionMetadataRequestTimeoutInMs() {
    return TimeUnit.MINUTES.toMillis(
            SubscriptionConfig.getInstance().getSubscriptionMetaSyncerSyncIntervalMinutes())
        * 2
        / 3;
  }

  public LockQueue getNodeLock() {
    return nodeLock;
  }

  public ProcedureScheduler getScheduler() {
    return scheduler;
  }

  public ReentrantLock getSchedulerLock() {
    return schedulerLock;
  }

  public ReentrantLock getSubmitRegionMigrateLock() {
    return submitRegionMigrateLock;
  }

  public RegionMaintainHandler getRegionMaintainHandler() {
    return regionMaintainHandler;
  }

  public RemoveDataNodeHandler getRemoveDataNodeHandler() {
    return removeDataNodeHandler;
  }

  private ConsensusManager getConsensusManager() {
    return configManager.getConsensusManager();
  }

  private NodeManager getNodeManager() {
    return configManager.getNodeManager();
  }

  private ClusterSchemaManager getClusterSchemaManager() {
    return configManager.getClusterSchemaManager();
  }

  private PartitionManager getPartitionManager() {
    return configManager.getPartitionManager();
  }

  private LoadManager getLoadManager() {
    return configManager.getLoadManager();
  }
}
