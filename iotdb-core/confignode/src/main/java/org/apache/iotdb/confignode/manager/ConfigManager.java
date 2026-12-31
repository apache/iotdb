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

package org.apache.iotdb.confignode.manager;

import org.apache.iotdb.common.rpc.thrift.TAINodeConfiguration;
import org.apache.iotdb.common.rpc.thrift.TAINodeLocation;
import org.apache.iotdb.common.rpc.thrift.TConfigNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TDataNodeConfiguration;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TExternalServiceListResp;
import org.apache.iotdb.common.rpc.thrift.TFlushReq;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TSchemaNode;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TSetConfigurationReq;
import org.apache.iotdb.common.rpc.thrift.TSetSpaceQuotaReq;
import org.apache.iotdb.common.rpc.thrift.TSetThrottleQuotaReq;
import org.apache.iotdb.common.rpc.thrift.TShowAppliedConfigurationsResp;
import org.apache.iotdb.common.rpc.thrift.TShowConfigurationResp;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.auth.AuthException;
import org.apache.iotdb.commons.auth.entity.PrivilegeUnion;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.NodeType;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.enums.RepairDataPartitionTableProgressState;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathDeserializeUtil;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapPseudoTPipeTransferRequest;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.table.AlterOrDropTableOperationType;
import org.apache.iotdb.commons.schema.table.TableNodeStatus;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.schema.tree.AlterTimeSeriesOperationType;
import org.apache.iotdb.commons.schema.ttl.TTLCache;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.snapshot.SnapshotProcessor;
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.commons.subscription.meta.consumer.SubscriptionProgressSnapshot;
import org.apache.iotdb.commons.utils.AuthUtils;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.audit.CNAuditLogger;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.conf.SystemPropertiesUtils;
import org.apache.iotdb.confignode.consensus.request.read.ainode.GetAINodeConfigurationPlan;
import org.apache.iotdb.confignode.consensus.request.read.database.CountDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.read.database.GetDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.read.datanode.GetDataNodeConfigurationPlan;
import org.apache.iotdb.confignode.consensus.request.read.partition.GetDataPartitionPlan;
import org.apache.iotdb.confignode.consensus.request.read.partition.GetNodePathsPartitionPlan;
import org.apache.iotdb.confignode.consensus.request.read.partition.GetOrCreateDataPartitionPlan;
import org.apache.iotdb.confignode.consensus.request.read.partition.GetOrCreateSchemaPartitionPlan;
import org.apache.iotdb.confignode.consensus.request.read.partition.GetSchemaPartitionPlan;
import org.apache.iotdb.confignode.consensus.request.read.region.GetRegionInfoListPlan;
import org.apache.iotdb.confignode.consensus.request.read.ttl.ShowTTLPlan;
import org.apache.iotdb.confignode.consensus.request.write.auth.AuthorPlan;
import org.apache.iotdb.confignode.consensus.request.write.confignode.RemoveConfigNodePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DatabaseSchemaPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetDataReplicationFactorPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetSchemaReplicationFactorPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTTLPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTimePartitionIntervalPlan;
import org.apache.iotdb.confignode.consensus.request.write.datanode.RemoveDataNodePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.CreateSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.response.ainode.AINodeRegisterResp;
import org.apache.iotdb.confignode.consensus.response.auth.PermissionInfoResp;
import org.apache.iotdb.confignode.consensus.response.database.CountDatabaseResp;
import org.apache.iotdb.confignode.consensus.response.database.DatabaseSchemaResp;
import org.apache.iotdb.confignode.consensus.response.datanode.ConfigurationResp;
import org.apache.iotdb.confignode.consensus.response.datanode.DataNodeConfigurationResp;
import org.apache.iotdb.confignode.consensus.response.datanode.DataNodeRegisterResp;
import org.apache.iotdb.confignode.consensus.response.datanode.DataNodeToStatusResp;
import org.apache.iotdb.confignode.consensus.response.partition.DataPartitionResp;
import org.apache.iotdb.confignode.consensus.response.partition.RegionInfoListResp;
import org.apache.iotdb.confignode.consensus.response.partition.SchemaNodeManagementResp;
import org.apache.iotdb.confignode.consensus.response.partition.SchemaPartitionResp;
import org.apache.iotdb.confignode.consensus.response.template.TemplateSetInfoResp;
import org.apache.iotdb.confignode.consensus.response.ttl.ShowTTLResp;
import org.apache.iotdb.confignode.consensus.statemachine.ConfigRegionStateMachine;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.manager.cq.CQManager;
import org.apache.iotdb.confignode.manager.externalservice.ExternalServiceInfo;
import org.apache.iotdb.confignode.manager.externalservice.ExternalServiceManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.node.ClusterNodeStartUtils;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.node.NodeMetrics;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.partition.PartitionMetrics;
import org.apache.iotdb.confignode.manager.partition.RegionGroupExtensionPolicy;
import org.apache.iotdb.confignode.manager.pipe.agent.PipeConfigNodeAgent;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaQuotaStatistics;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionManager;
import org.apache.iotdb.confignode.persistence.ClusterInfo;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.persistence.TTLInfo;
import org.apache.iotdb.confignode.persistence.TriggerInfo;
import org.apache.iotdb.confignode.persistence.UDFInfo;
import org.apache.iotdb.confignode.persistence.auth.AuthorInfo;
import org.apache.iotdb.confignode.persistence.cq.CQInfo;
import org.apache.iotdb.confignode.persistence.executor.ConfigPlanExecutor;
import org.apache.iotdb.confignode.persistence.node.NodeInfo;
import org.apache.iotdb.confignode.persistence.partition.PartitionInfo;
import org.apache.iotdb.confignode.persistence.pipe.PipeInfo;
import org.apache.iotdb.confignode.persistence.quota.QuotaInfo;
import org.apache.iotdb.confignode.persistence.schema.ClusterSchemaInfo;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.rpc.thrift.TAINodeRegisterReq;
import org.apache.iotdb.confignode.rpc.thrift.TAINodeRestartReq;
import org.apache.iotdb.confignode.rpc.thrift.TAINodeRestartResp;
import org.apache.iotdb.confignode.rpc.thrift.TAlterEncodingCompressorReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterLogicalViewReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterTimeSeriesReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TAuthizedPatternTreeResp;
import org.apache.iotdb.confignode.rpc.thrift.TAutoSyncViewColumnsReq;
import org.apache.iotdb.confignode.rpc.thrift.TAutoSyncViewColumnsResp;
import org.apache.iotdb.confignode.rpc.thrift.TCloseConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TClusterParameters;
import org.apache.iotdb.confignode.rpc.thrift.TConfigNodeRegisterReq;
import org.apache.iotdb.confignode.rpc.thrift.TConfigNodeRegisterResp;
import org.apache.iotdb.confignode.rpc.thrift.TCountTimeSlotListReq;
import org.apache.iotdb.confignode.rpc.thrift.TCountTimeSlotListResp;
import org.apache.iotdb.confignode.rpc.thrift.TCreateCQReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateExternalServiceReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateFunctionReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipePluginReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTableViewReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTriggerReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeLeaseRecoveryResp;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeRegisterReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeRestartReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeRestartResp;
import org.apache.iotdb.confignode.rpc.thrift.TDataPartitionTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDeactivateSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteDatabasesReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteLogicalViewReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTableDeviceReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTableDeviceResp;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTimeSeriesReq;
import org.apache.iotdb.confignode.rpc.thrift.TDescTable4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TDescTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TDropCQReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropFunctionReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipePluginReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropSubscriptionReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropTriggerReq;
import org.apache.iotdb.confignode.rpc.thrift.TExtendRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TFetchTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllPipeInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllSubscriptionInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllTopicInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetCommitProgressReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetCommitProgressResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetDataNodeLocationsResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetDatabaseReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetJarInListReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetJarInListResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetLocationForTriggerResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetPipePluginTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionGroupsByTimeReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionGroupsByTimeResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionIdReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionIdResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetSeriesSlotListReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetSeriesSlotListResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTemplateResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTimeSlotListReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetTimeSlotListResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTriggerTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetUDFTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetUdfTableReq;
import org.apache.iotdb.confignode.rpc.thrift.TMigrateRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TNodeVersionInfo;
import org.apache.iotdb.confignode.rpc.thrift.TPermissionInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TPipeConfigTransferReq;
import org.apache.iotdb.confignode.rpc.thrift.TPipeConfigTransferResp;
import org.apache.iotdb.confignode.rpc.thrift.TReconstructRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TRegionRouteMapResp;
import org.apache.iotdb.confignode.rpc.thrift.TRemoveRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaNodeManagementResp;
import org.apache.iotdb.confignode.rpc.thrift.TSchemaPartitionTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TSetDataNodeStatusReq;
import org.apache.iotdb.confignode.rpc.thrift.TSetSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowAINodesResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowCQResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowClusterResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowConfigNodes4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowConfigNodesResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDataNodes4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDataNodesResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDatabaseResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDeleteTimeSeriesProceduresResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDropTableProceduresResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipePluginReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowRepairDataPartitionTableProgressResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowSubscriptionReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowSubscriptionResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTable4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowThrottleReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowTopicResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowVariablesResp;
import org.apache.iotdb.confignode.rpc.thrift.TSpaceQuotaResp;
import org.apache.iotdb.confignode.rpc.thrift.TStartPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TStopPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TSubscribeReq;
import org.apache.iotdb.confignode.rpc.thrift.TSubscriptionProgressInfo;
import org.apache.iotdb.confignode.rpc.thrift.TThrottleQuotaResp;
import org.apache.iotdb.confignode.rpc.thrift.TTimeSlotList;
import org.apache.iotdb.confignode.rpc.thrift.TUnsetSchemaTemplateReq;
import org.apache.iotdb.confignode.rpc.thrift.TUnsubscribeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.schemaengine.template.TemplateAlterOperationType;
import org.apache.iotdb.db.schemaengine.template.alter.TemplateAlterOperationUtil;
import org.apache.iotdb.mpp.rpc.thrift.TConsensusSubscriptionQueueReadiness;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressResp;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.conf.IoTDBConstant.ONE_LEVEL_PATH_WILDCARD;
import static org.apache.iotdb.commons.schema.table.Audit.TABLE_MODEL_AUDIT_DATABASE;
import static org.apache.iotdb.commons.schema.table.Audit.TREE_MODEL_AUDIT_DATABASE;

/** Entry of all management, AssignPartitionManager, AssignRegionManager. */
public class ConfigManager implements IManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(ConfigManager.class);

  private static final ConfigNodeConfig CONF = ConfigNodeDescriptor.getInstance().getConf();
  private static final CommonConfig COMMON_CONF = CommonDescriptor.getInstance().getConfig();
  private static final long REGION_ROUTE_MAP_RETRY_INTERVAL_IN_MS = 100;
  private static final long MAX_REGION_ROUTE_MAP_WAIT_TIMEOUT_IN_MS = TimeUnit.SECONDS.toMillis(30);

  /** Manage PartitionTable read/write requests through the ConsensusLayer. */
  private final AtomicReference<ConsensusManager> consensusManager = new AtomicReference<>();

  /** Manage cluster-level info */
  private final ClusterManager clusterManager;

  /** Manage cluster node. */
  protected NodeManager nodeManager;

  /** Manage cluster schema engine. */
  private final ClusterSchemaManager clusterSchemaManager;

  /** Manage cluster regions and partitions. */
  private final PartitionManager partitionManager;

  /** Manage cluster authorization. */
  private PermissionManager permissionManager;

  /** Manage load balancing. */
  protected LoadManager loadManager;

  /** Manage procedure. */
  private final ProcedureManager procedureManager;

  /** ExternalService. */
  private final ExternalServiceManager externalServiceManager;

  /** UDF. */
  private final UDFManager udfManager;

  /** Manage Trigger. */
  private final TriggerManager triggerManager;

  /** CQ. */
  private final CQManager cqManager;

  /** Pipe */
  private final PipeManager pipeManager;

  /** Manage quotas */
  private final ClusterQuotaManager clusterQuotaManager;

  /** TTL */
  private final TTLManager ttlManager;

  /** Subscription */
  private final SubscriptionManager subscriptionManager;

  private final ConfigRegionStateMachine stateMachine;

  private final RetryFailedTasksThread retryFailedTasksThread;
  private final CNAuditLogger auditLogger;

  private static final String DATABASE = "\tDatabase=";
  private static final List<String> WAL_THROTTLE_THRESHOLD_KEYS =
      Arrays.asList("iot_consensus_throttle_threshold_in_byte", "wal_throttle_threshold_in_byte");

  public ConfigManager() throws IOException {
    // Build the persistence module
    ConfigManagerContext context = createConfigManagerContext();
    context.clusterInfo = new ClusterInfo();
    context.nodeInfo = new NodeInfo();
    context.clusterSchemaInfo = new ClusterSchemaInfo();
    context.partitionInfo = new PartitionInfo();
    context.authorInfo = createAuthorInfo();
    context.procedureInfo = new ProcedureInfo(this);
    context.udfInfo = new UDFInfo();
    context.triggerInfo = new TriggerInfo();
    context.cqInfo = new CQInfo();
    context.externalServiceInfo = new ExternalServiceInfo();
    this.permissionManager = createPermissionManager(context.authorInfo);
    context.pipeInfo = new PipeInfo(userName -> this.permissionManager.login4Pipe(userName, null));
    context.quotaInfo = new QuotaInfo();
    context.ttlInfo = new TTLInfo();
    context.subscriptionInfo = new SubscriptionInfo();
    initAdditionalInfos(context);
    // Build state machine and executor
    ConfigPlanExecutor executor = createConfigPlanExecutor(context);
    this.stateMachine = new ConfigRegionStateMachine(this, executor);

    // Build the manager module
    this.clusterManager = new ClusterManager(this, context.clusterInfo);
    setNodeManager(context.nodeInfo);
    this.clusterSchemaManager =
        new ClusterSchemaManager(
            this,
            context.clusterSchemaInfo,
            new ClusterSchemaQuotaStatistics(
                COMMON_CONF.getSeriesLimitThreshold(), COMMON_CONF.getDeviceLimitThreshold()));
    this.partitionManager = new PartitionManager(this, context.partitionInfo);
    this.procedureManager = createProcedureManager(context.procedureInfo);
    this.externalServiceManager = new ExternalServiceManager(this);
    this.udfManager = new UDFManager(this, context.udfInfo);
    this.triggerManager = new TriggerManager(this, context.triggerInfo);
    this.cqManager = new CQManager(this);
    this.pipeManager = new PipeManager(this, context.pipeInfo);
    this.subscriptionManager = new SubscriptionManager(this, context.subscriptionInfo);
    this.auditLogger = new CNAuditLogger(this);

    // 1. keep PipeManager initialization before LoadManager initialization, because
    // LoadManager will register PipeManager as a listener.
    // 2. keep RetryFailedTasksThread initialization after LoadManager initialization,
    // because RetryFailedTasksThread will keep a reference of LoadManager.
    setLoadManager();

    this.retryFailedTasksThread = new RetryFailedTasksThread(this);
    this.clusterQuotaManager = new ClusterQuotaManager(this, context.quotaInfo);
    this.ttlManager = new TTLManager(this, context.ttlInfo);
  }

  public void initConsensusManager() throws IOException {
    this.consensusManager.set(new ConsensusManager(this, this.stateMachine));
    this.consensusManager.get().start();
  }

  protected PermissionManager createPermissionManager(AuthorInfo authorInfo) {
    return new PermissionManager(this, authorInfo);
  }

  protected ProcedureManager createProcedureManager(ProcedureInfo procedureInfo) {
    return new ProcedureManager(this, procedureInfo);
  }

  protected AuthorInfo createAuthorInfo() {
    return new AuthorInfo();
  }

  protected ConfigManagerContext createConfigManagerContext() {
    return new ConfigManagerContext();
  }

  protected void initAdditionalInfos(final ConfigManagerContext context) {}

  protected ConfigPlanExecutor createConfigPlanExecutor(final ConfigManagerContext context) {
    return new ConfigPlanExecutor(context);
  }

  protected void setNodeManager(NodeInfo nodeInfo) {
    this.nodeManager = new NodeManager(this, nodeInfo);
  }

  protected void setLoadManager() {
    this.loadManager = new LoadManager(this);
  }

  public void close() throws IOException {
    if (partitionManager != null) {
      partitionManager.getRegionMaintainer().shutdown();
    }
    if (procedureManager != null) {
      procedureManager.stopExecutor();
    }
    if (consensusManager.get() != null) {
      consensusManager.get().close();
    }
  }

  @Override
  public DataSet getSystemConfiguration() {
    TSStatus status = confirmLeader();
    ConfigurationResp dataSet;
    // Notice: The Seed-ConfigNode must also have the privilege to give system configuration.
    // Otherwise, the IoTDB-cluster will not have the ability to restart from scratch.
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || ConfigNodeDescriptor.getInstance().isSeedConfigNode()
        || SystemPropertiesUtils.isSeedConfigNode()) {
      dataSet = (ConfigurationResp) nodeManager.getSystemConfiguration();
    } else {
      dataSet = new ConfigurationResp();
      dataSet.setStatus(status);
    }
    return dataSet;
  }

  @Override
  public synchronized DataSet registerDataNode(TDataNodeRegisterReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status = ClusterNodeStartUtils.confirmDataNodeRegistration(req, this);
      if (!req.isPreCheck() && status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return nodeManager.registerDataNode(req);
      }
    }
    DataNodeRegisterResp resp = new DataNodeRegisterResp();
    resp.setStatus(status);
    resp.setConfigNodeList(getNodeManager().getRegisteredConfigNodes());
    return resp;
  }

  @Override
  public TDataNodeRestartResp restartDataNode(TDataNodeRestartReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status =
          ClusterNodeStartUtils.confirmNodeRestart(
              NodeType.DataNode,
              req.getClusterName(),
              req.getClusterId(),
              req.getDataNodeConfiguration().getLocation().getDataNodeId(),
              req.getDataNodeConfiguration().getLocation(),
              this);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return nodeManager.updateDataNodeIfNecessary(req);
      }
    }
    return new TDataNodeRestartResp()
        .setStatus(status)
        .setConfigNodeList(getNodeManager().getRegisteredConfigNodes());
  }

  @Override
  public DataSet removeDataNode(RemoveDataNodePlan removeDataNodePlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return nodeManager.removeDataNode(removeDataNodePlan);
    } else {
      DataNodeToStatusResp dataSet = new DataNodeToStatusResp();
      dataSet.setStatus(status);
      return dataSet;
    }
  }

  @Override
  public TAINodeRestartResp restartAINode(TAINodeRestartReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status =
          ClusterNodeStartUtils.confirmNodeRestart(
              NodeType.AINode,
              req.getClusterName(),
              req.getClusterId(),
              req.getAiNodeConfiguration().getLocation().getAiNodeId(),
              req.getAiNodeConfiguration().getLocation(),
              this);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return nodeManager.updateAINodeIfNecessary(req);
      }
    }
    return new TAINodeRestartResp()
        .setStatus(status)
        .setConfigNodeList(getNodeManager().getRegisteredConfigNodes());
  }

  @Override
  public TSStatus removeAINode() {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return nodeManager.removeAINode();
    } else {
      return status;
    }
  }

  @Override
  public TSStatus reportDataNodeShutdown(TDataNodeLocation dataNodeLocation) {
    return reportNodeShutdown(dataNodeLocation.getDataNodeId());
  }

  private TSStatus reportNodeShutdown(int nodeId) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status = getLoadManager().trySetNodeStatus(nodeId, NodeStatus.Stopped, false);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.info(
            ManagerMessages.LOG_NODE_ARG_REPORTED_SHUTDOWN_CURRENT_STATUS_IS_ARG_A375D665,
            nodeId,
            getLoadManager().getNodeStatus(nodeId));
      }
    }
    return status;
  }

  @Override
  public DataSet getDataNodeConfiguration(
      GetDataNodeConfigurationPlan getDataNodeConfigurationPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return nodeManager.getDataNodeConfiguration(getDataNodeConfigurationPlan);
    } else {
      DataNodeConfigurationResp dataSet = new DataNodeConfigurationResp();
      dataSet.setStatus(status);
      return dataSet;
    }
  }

  @Override
  public DataSet getAINodeConfiguration(GetAINodeConfigurationPlan getAINodeConfigurationPlan) {
    return nodeManager.getAINodeConfiguration(getAINodeConfigurationPlan);
  }

  @Override
  public TShowClusterResp showCluster() {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      List<TConfigNodeLocation> configNodeLocations = getNodeManager().getRegisteredConfigNodes();
      configNodeLocations.sort(Comparator.comparingInt(TConfigNodeLocation::getConfigNodeId));
      List<TDataNodeLocation> dataNodeLocations =
          getNodeManager().getRegisteredDataNodes().stream()
              .map(TDataNodeConfiguration::getLocation)
              .sorted(Comparator.comparingInt(TDataNodeLocation::getDataNodeId))
              .collect(Collectors.toList());
      Map<Integer, TNodeVersionInfo> nodeVersionInfo = getNodeManager().getNodeVersionInfo();
      Map<Integer, NodeStatistics> nodeStatisticsSnapshot =
          getLoadManager().getNodeStatisticsSnapshot();
      Map<Integer, String> nodeStatus = new HashMap<>();
      Map<Integer, String> nodeStatusReason = new HashMap<>();
      nodeStatisticsSnapshot.forEach(
          (nodeId, statistics) -> {
            nodeStatus.put(nodeId, statistics.getStatus().getStatus());
            if (statistics.getStatusReason() != null) {
              nodeStatusReason.put(nodeId, statistics.getStatusReason());
            }
          });
      configNodeLocations.forEach(
          configNodeLocation ->
              nodeStatus.putIfAbsent(
                  configNodeLocation.getConfigNodeId(), NodeStatus.Unknown.toString()));
      dataNodeLocations.forEach(
          dataNodeLocation ->
              nodeStatus.putIfAbsent(
                  dataNodeLocation.getDataNodeId(), NodeStatus.Unknown.toString()));

      List<TAINodeLocation> aiNodeLocations =
          getNodeManager().getRegisteredAINodes().stream()
              .map(TAINodeConfiguration::getLocation)
              .sorted(Comparator.comparingInt(TAINodeLocation::getAiNodeId))
              .collect(Collectors.toList());
      aiNodeLocations.forEach(
          aiNodeLocation ->
              nodeStatus.putIfAbsent(aiNodeLocation.getAiNodeId(), NodeStatus.Unknown.toString()));

      return new TShowClusterResp()
          .setStatus(status)
          .setConfigNodeList(configNodeLocations)
          .setDataNodeList(dataNodeLocations)
          .setAiNodeList(aiNodeLocations)
          .setNodeStatus(nodeStatus)
          .setNodeStatusReason(nodeStatusReason)
          .setNodeVersionInfo(nodeVersionInfo);
    } else {
      return new TShowClusterResp()
          .setStatus(status)
          .setConfigNodeList(Collections.emptyList())
          .setDataNodeList(Collections.emptyList())
          .setAiNodeList(Collections.emptyList())
          .setNodeStatus(Collections.emptyMap())
          .setNodeStatusReason(Collections.emptyMap())
          .setNodeVersionInfo(Collections.emptyMap());
    }
  }

  @Override
  public TShowVariablesResp showVariables() {
    TSStatus status = confirmLeader();
    TShowVariablesResp resp = new TShowVariablesResp();
    resp.setStatus(status);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      resp.setClusterParameters(getClusterParameters());
    }
    return resp;
  }

  public TClusterParameters getClusterParameters() {
    TClusterParameters clusterParameters = new TClusterParameters();
    clusterParameters.setClusterName(CONF.getClusterName());
    clusterParameters.setConfigNodeConsensusProtocolClass(
        CONF.getConfigNodeConsensusProtocolClass());
    clusterParameters.setDataRegionConsensusProtocolClass(
        CONF.getDataRegionConsensusProtocolClass());
    clusterParameters.setSchemaRegionConsensusProtocolClass(
        CONF.getSchemaRegionConsensusProtocolClass());
    clusterParameters.setSeriesPartitionSlotNum(CONF.getSeriesSlotNum());
    clusterParameters.setSeriesPartitionExecutorClass(CONF.getSeriesPartitionExecutorClass());
    clusterParameters.setTimePartitionOrigin(COMMON_CONF.getTimePartitionOrigin());
    clusterParameters.setTimePartitionInterval(COMMON_CONF.getTimePartitionInterval());
    clusterParameters.setDataReplicationFactor(CONF.getDataReplicationFactor());
    clusterParameters.setSchemaReplicationFactor(CONF.getSchemaReplicationFactor());
    clusterParameters.setDataRegionPerDataNode(CONF.getDataRegionPerDataNode());
    clusterParameters.setSchemaRegionPerDataNode(CONF.getSchemaRegionPerDataNode());
    clusterParameters.setDiskSpaceWarningThreshold(COMMON_CONF.getDiskSpaceWarningThreshold());
    clusterParameters.setReadConsistencyLevel(CONF.getReadConsistencyLevel());
    clusterParameters.setTimestampPrecision(COMMON_CONF.getTimestampPrecision());
    clusterParameters.setSchemaEngineMode(COMMON_CONF.getSchemaEngineMode());
    clusterParameters.setTagAttributeTotalSize(COMMON_CONF.getTagAttributeTotalSize());
    clusterParameters.setDatabaseLimitThreshold(COMMON_CONF.getDatabaseLimitThreshold());
    return clusterParameters;
  }

  @Override
  public TSStatus setTTL(SetTTLPlan setTTLPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      if (setTTLPlan.getTTL() == TTLCache.NULL_TTL) {
        return ttlManager.unsetTTL(setTTLPlan, false);
      } else {
        return ttlManager.setTTL(setTTLPlan, false);
      }
    } else {
      return status;
    }
  }

  @Override
  public TSStatus setSchemaReplicationFactor(
      SetSchemaReplicationFactorPlan setSchemaReplicationFactorPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      synchronized (procedureManager) {
        if (procedureManager.hasPendingFullDatabaseTimeSeriesDeletion(
            setSchemaReplicationFactorPlan.getDatabase())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        return clusterSchemaManager.setSchemaReplicationFactor(setSchemaReplicationFactorPlan);
      }
    } else {
      return status;
    }
  }

  @Override
  public TSStatus setDataReplicationFactor(
      SetDataReplicationFactorPlan setDataReplicationFactorPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      synchronized (procedureManager) {
        if (procedureManager.hasPendingFullDatabaseTimeSeriesDeletion(
            setDataReplicationFactorPlan.getDatabase())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        return clusterSchemaManager.setDataReplicationFactor(setDataReplicationFactorPlan);
      }
    } else {
      return status;
    }
  }

  @Override
  public TSStatus setTimePartitionInterval(
      SetTimePartitionIntervalPlan setTimePartitionIntervalPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      synchronized (procedureManager) {
        if (procedureManager.hasPendingFullDatabaseTimeSeriesDeletion(
            setTimePartitionIntervalPlan.getDatabase())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        return clusterSchemaManager.setTimePartitionInterval(setTimePartitionIntervalPlan);
      }
    } else {
      return status;
    }
  }

  @Override
  public DataSet countMatchedDatabases(CountDatabasePlan countDatabasePlan) {
    TSStatus status = confirmLeader();
    CountDatabaseResp result = new CountDatabaseResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return clusterSchemaManager.countMatchedDatabases(countDatabasePlan);
    } else {
      result.setStatus(status);
    }
    return result;
  }

  @Override
  public DataSet getMatchedDatabaseSchemas(GetDatabasePlan getDatabaseReq) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return clusterSchemaManager.getMatchedDatabaseSchema(getDatabaseReq);
    } else {
      DatabaseSchemaResp dataSet = new DatabaseSchemaResp();
      dataSet.setStatus(status);
      return dataSet;
    }
  }

  @Override
  public DataSet showTTL(ShowTTLPlan showTTLPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return ttlManager.showTTL(showTTLPlan);
    } else {
      ShowTTLResp resp = new ShowTTLResp();
      resp.setStatus(status);
      return resp;
    }
  }

  @Override
  public TSStatus setDatabase(final DatabaseSchemaPlan databaseSchemaPlan) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      synchronized (procedureManager) {
        if (procedureManager.hasPendingFullDatabaseTimeSeriesDeletion(
            databaseSchemaPlan.getSchema().getName())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        return clusterSchemaManager.setDatabase(databaseSchemaPlan, false);
      }
    } else {
      return status;
    }
  }

  @Override
  public TSStatus alterDatabase(final DatabaseSchemaPlan databaseSchemaPlan) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      synchronized (procedureManager) {
        if (procedureManager.hasPendingFullDatabaseTimeSeriesDeletion(
            databaseSchemaPlan.getSchema().getName())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        return clusterSchemaManager.alterDatabase(databaseSchemaPlan, false);
      }
    } else {
      return status;
    }
  }

  @Override
  public synchronized TSStatus deleteDatabases(final TDeleteDatabasesReq tDeleteReq) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final List<String> deletedPaths = tDeleteReq.getPrefixPathList();

      // remove wild
      final Map<String, TDatabaseSchema> deleteDatabaseSchemaMap =
          getClusterSchemaManager()
              .getMatchedDatabaseSchemasByName(
                  deletedPaths, tDeleteReq.isSetIsTableModel() && tDeleteReq.isIsTableModel());

      // remove audit databases
      deleteDatabaseSchemaMap.remove(TREE_MODEL_AUDIT_DATABASE);
      deleteDatabaseSchemaMap.remove(TABLE_MODEL_AUDIT_DATABASE);

      if (deleteDatabaseSchemaMap.isEmpty()) {
        return RpcUtils.getStatus(
            TSStatusCode.PATH_NOT_EXIST.getStatusCode(),
            String.format(
                ManagerMessages.EXCEPTION_PATH_ARG_DOES_NOT_EXIST_3B3B812E,
                Arrays.toString(deletedPaths.toArray())));
      }

      return procedureManager.deleteDatabases(
          new ArrayList<>(deleteDatabaseSchemaMap.values()),
          tDeleteReq.isSetIsGeneratedByPipe() && tDeleteReq.isIsGeneratedByPipe());
    } else {
      return status;
    }
  }

  private List<TSeriesPartitionSlot> calculateRelatedSlot(
      final PartialPath path, final PartialPath database) {
    // The path contains `**`
    if (path.getFullPath().contains(IoTDBConstant.MULTI_LEVEL_PATH_WILDCARD)) {
      return new ArrayList<>();
    }
    // with database = root.sg, path = root.*.d1
    // convert path = root.sg.d1
    final List<PartialPath> innerPathList = path.alterPrefixPath(database);
    if (innerPathList.isEmpty()) {
      return new ArrayList<>();
    }
    final String[] devicePath =
        Arrays.copyOf(innerPathList.get(0).getNodes(), innerPathList.get(0).getNodeLength() - 1);
    // root.sg1.*.d1
    for (final String node : devicePath) {
      if (node.contains(IoTDBConstant.ONE_LEVEL_PATH_WILDCARD)) {
        return Collections.emptyList();
      }
    }
    return Collections.singletonList(
        getPartitionManager()
            .getSeriesPartitionSlot(IDeviceID.Factory.DEFAULT_FACTORY.create(devicePath)));
  }

  @Override
  public TSchemaPartitionTableResp getSchemaPartition(
      final PathPatternTree patternTree, boolean needAuditDB) {
    // Construct empty response

    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final TSchemaPartitionTableResp resp = new TSchemaPartitionTableResp();
      return resp.setStatus(status);
    }

    // Build GetSchemaPartitionPlan
    final Map<String, Set<TSeriesPartitionSlot>> partitionSlotsMap = new HashMap<>();
    final List<PartialPath> relatedPaths = patternTree.getAllPathPatterns();
    final List<String> allDatabases = getClusterSchemaManager().getDatabaseNames(false);
    final List<PartialPath> allDatabasePaths = new ArrayList<>();
    Iterator<String> iterator = allDatabases.iterator();
    while (iterator.hasNext()) {
      String database = iterator.next();
      if (!needAuditDB && TREE_MODEL_AUDIT_DATABASE.equalsIgnoreCase(database)) {
        iterator.remove();
        continue;
      }
      try {
        allDatabasePaths.add(PartialPath.getQualifiedDatabasePartialPath(database));
      } catch (final IllegalPathException e) {
        throw new RuntimeException(e);
      }
    }
    final Map<String, Boolean> scanAllRegions = new HashMap<>();
    for (final PartialPath path : relatedPaths) {
      for (int i = 0; i < allDatabases.size(); i++) {
        final String database = allDatabases.get(i);
        final PartialPath databasePath = allDatabasePaths.get(i);
        if (path.overlapWithFullPathPrefix(databasePath) && !scanAllRegions.containsKey(database)) {
          final List<TSeriesPartitionSlot> relatedSlot = calculateRelatedSlot(path, databasePath);
          if (relatedSlot.isEmpty()) {
            scanAllRegions.put(database, true);
            partitionSlotsMap.put(database, new HashSet<>());
          } else {
            partitionSlotsMap.computeIfAbsent(database, k -> new HashSet<>()).addAll(relatedSlot);
          }
        }
      }
    }

    final Map<String, List<TSeriesPartitionSlot>> databaseSlotMap = new HashMap<>();
    partitionSlotsMap.forEach((db, slots) -> databaseSlotMap.put(db, new ArrayList<>(slots)));
    return getSchemaPartition(databaseSlotMap);
  }

  @Override
  public TSchemaPartitionTableResp getSchemaPartition(
      final Map<String, List<TSeriesPartitionSlot>> dbSlotMap) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TSchemaPartitionTableResp().setStatus(status);
    }

    // Construct empty response
    TSchemaPartitionTableResp resp = new TSchemaPartitionTableResp();
    // Return empty resp if the partitionSlotsMap is empty
    if (dbSlotMap.isEmpty()) {
      return resp.setStatus(StatusUtils.OK).setSchemaPartitionTable(new HashMap<>());
    }

    final GetSchemaPartitionPlan getSchemaPartitionPlan =
        new GetSchemaPartitionPlan(
            dbSlotMap.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new ArrayList<>(e.getValue()))));
    final SchemaPartitionResp queryResult =
        partitionManager.getSchemaPartition(getSchemaPartitionPlan);
    resp = queryResult.convertToRpcSchemaPartitionTableResp();

    LOGGER.debug(ManagerMessages.GETSCHEMAPARTITION_RECEIVE_PATHS_RETURN, dbSlotMap, resp);

    return resp;
  }

  @Override
  public TSchemaPartitionTableResp getOrCreateSchemaPartition(final PathPatternTree patternTree) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // Construct empty response
      final TSchemaPartitionTableResp resp = new TSchemaPartitionTableResp();
      return resp.setStatus(status);
    }

    final List<IDeviceID> devicePaths = patternTree.getAllDevicePatterns();
    final List<String> databases = getClusterSchemaManager().getDatabaseNames(false);

    // Build GetOrCreateSchemaPartitionPlan
    final Map<String, Set<TSeriesPartitionSlot>> partitionSlotsMap = new HashMap<>();
    for (final IDeviceID deviceID : devicePaths) {
      for (final String database : databases) {
        if (PathUtils.isStartWith(deviceID, database)) {
          partitionSlotsMap
              .computeIfAbsent(database, key -> new HashSet<>())
              .add(getPartitionManager().getSeriesPartitionSlot(deviceID));
          break;
        }
      }
    }

    final Map<String, List<TSeriesPartitionSlot>> partitionSlotListMap = new HashMap<>();
    partitionSlotsMap.forEach((db, slots) -> partitionSlotListMap.put(db, new ArrayList<>(slots)));
    return getOrCreateSchemaPartition(partitionSlotListMap);
  }

  @Override
  public TSchemaPartitionTableResp getOrCreateSchemaPartition(
      final Map<String, List<TSeriesPartitionSlot>> dbSlotMap) {

    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // Construct empty response
      TSchemaPartitionTableResp resp = new TSchemaPartitionTableResp();
      return resp.setStatus(status);
    }

    // Construct empty response
    TSchemaPartitionTableResp resp;
    GetOrCreateSchemaPartitionPlan getOrCreateSchemaPartitionPlan =
        new GetOrCreateSchemaPartitionPlan(dbSlotMap);

    SchemaPartitionResp queryResult =
        partitionManager.getOrCreateSchemaPartition(getOrCreateSchemaPartitionPlan);
    resp = queryResult.convertToRpcSchemaPartitionTableResp();

    if (CONF.isEnablePrintingNewlyCreatedPartition()) {
      printNewCreatedSchemaPartition(dbSlotMap, resp);
    }

    return resp;
  }

  private String partitionTableRespToString(TSchemaPartitionTableResp resp) {
    final String lineSeparator = System.lineSeparator();
    StringBuilder schemaPartitionRespString = new StringBuilder("{");
    schemaPartitionRespString
        .append(lineSeparator)
        .append("\tTSStatus=")
        .append(resp.getStatus().getCode())
        .append(",");
    Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable =
        resp.getSchemaPartitionTable();
    for (Map.Entry<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> databaseEntry :
        schemaPartitionTable.entrySet()) {
      String database = databaseEntry.getKey();
      schemaPartitionRespString
          .append(lineSeparator)
          .append(DATABASE)
          .append(database)
          .append(": {");
      for (Map.Entry<TSeriesPartitionSlot, TConsensusGroupId> slotEntry :
          databaseEntry.getValue().entrySet()) {
        schemaPartitionRespString
            .append(lineSeparator)
            .append("\t\t")
            .append(slotEntry.getKey())
            .append(", ")
            .append(slotEntry.getValue())
            .append(",");
      }
      schemaPartitionRespString.append(lineSeparator).append("\t},");
    }
    schemaPartitionRespString.append(lineSeparator).append("}");
    return schemaPartitionRespString.toString();
  }

  private void printNewCreatedSchemaPartition(
      Map<String, List<TSeriesPartitionSlot>> databaseNameSlotMap, TSchemaPartitionTableResp resp) {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          ManagerMessages
              .GETORCREATESCHEMAPARTITION_RECEIVE_DATABASENAMESLOTMAP_RETURN_TSCHEMAPARTITIONTABLERESP,
          System.lineSeparator(),
          databaseNameSlotMap,
          partitionTableRespToString(resp));
    }
  }

  private void printNewCreatedSchemaPartition(
      List<IDeviceID> deviceIDS, TSchemaPartitionTableResp resp) {
    final String lineSeparator = System.lineSeparator();
    StringBuilder devicePathString = new StringBuilder("{");
    for (IDeviceID deviceID : deviceIDS) {
      devicePathString.append(lineSeparator).append("\t").append(deviceID).append(",");
    }
    devicePathString.append(lineSeparator).append("}");

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          ManagerMessages
              .GETORCREATESCHEMAPARTITION_RECEIVE_PATHPATTERNTREE_RETURN_TSCHEMAPARTITIONTABLERESP,
          lineSeparator,
          devicePathString,
          partitionTableRespToString(resp));
    }
  }

  @Override
  public TSchemaNodeManagementResp getNodePathsPartition(
      PartialPath partialPath, PathPatternTree scope, Integer level, boolean needAuditDB) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      GetNodePathsPartitionPlan getNodePathsPartitionPlan = new GetNodePathsPartitionPlan();
      getNodePathsPartitionPlan.setPartialPath(partialPath);
      getNodePathsPartitionPlan.setScope(scope);
      getNodePathsPartitionPlan.setNeedAuditDB(needAuditDB);
      if (null != level) {
        getNodePathsPartitionPlan.setLevel(level);
      }
      SchemaNodeManagementResp resp =
          partitionManager.getNodePathsPartition(getNodePathsPartitionPlan);
      TSchemaNodeManagementResp result =
          resp.convertToRpcSchemaNodeManagementPartitionResp(
              getLoadManager().getRegionPriorityMap());
      printNodePathsPartition(partialPath, scope, level, result);
      return result;
    } else {
      return new TSchemaNodeManagementResp().setStatus(status);
    }
  }

  private void printNodePathsPartition(
      PartialPath partialPath,
      PathPatternTree scope,
      Integer level,
      TSchemaNodeManagementResp resp) {
    final String lineSeparator = System.lineSeparator();

    StringBuilder devicePathString = new StringBuilder("{");
    for (IDeviceID deviceID : scope.getAllDevicePatterns()) {
      devicePathString.append(lineSeparator).append("\t").append(deviceID).append(",");
    }
    devicePathString.append(lineSeparator).append("}");

    StringBuilder schemaNodeManagementRespString = new StringBuilder("{");
    schemaNodeManagementRespString
        .append(lineSeparator)
        .append("\tTSStatus=")
        .append(resp.getStatus().getCode())
        .append(",");
    Map<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> schemaRegionMap =
        resp.getSchemaRegionMap();
    for (Map.Entry<String, Map<TSeriesPartitionSlot, TRegionReplicaSet>> databaseEntry :
        schemaRegionMap.entrySet()) {
      String database = databaseEntry.getKey();
      schemaNodeManagementRespString
          .append(lineSeparator)
          .append(DATABASE)
          .append(database)
          .append(": {");
      for (Map.Entry<TSeriesPartitionSlot, TRegionReplicaSet> regionEntry :
          databaseEntry.getValue().entrySet()) {
        schemaNodeManagementRespString
            .append(lineSeparator)
            .append("\t\tSeriesSlot: ")
            .append(regionEntry.getKey())
            .append(", RegionGroup: {")
            .append("id: ")
            .append(regionEntry.getValue().getRegionId().getId())
            .append(", DataNodes: ")
            .append(
                regionEntry.getValue().getDataNodeLocations().stream()
                    .map(TDataNodeLocation::getDataNodeId)
                    .collect(Collectors.toList()))
            .append("}");
      }
      schemaNodeManagementRespString.append(lineSeparator).append("\t},");
    }

    schemaNodeManagementRespString.append("matchedNode: {");
    for (TSchemaNode matchedNode : resp.getMatchedNode()) {
      schemaNodeManagementRespString.append(lineSeparator).append("\t\t").append(matchedNode);
    }
    schemaNodeManagementRespString.append(lineSeparator).append("\t}");

    schemaNodeManagementRespString.append(lineSeparator).append("}");
    LOGGER.info(
        ManagerMessages.GETNODEPATHSPARTITION_RECEIVED_PARTIALPATH_LEVEL_PATHPATTERNTREE_RESP,
        lineSeparator,
        partialPath,
        level,
        devicePathString,
        schemaNodeManagementRespString);
  }

  @Override
  public TDataPartitionTableResp getDataPartition(GetDataPartitionPlan getDataPartitionPlan) {
    // Construct empty response
    TDataPartitionTableResp resp = new TDataPartitionTableResp();

    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setStatus(status);
    }
    DataPartitionResp queryResult = partitionManager.getDataPartition(getDataPartitionPlan);

    resp = queryResult.convertToTDataPartitionTableResp();

    LOGGER.debug(
        ManagerMessages.GETDATAPARTITION_INTERFACE_RECEIVE_PARTITIONSLOTSMAP_RETURN,
        getDataPartitionPlan.getPartitionSlotsMap(),
        resp);

    return resp;
  }

  @Override
  public TDataPartitionTableResp getOrCreateDataPartition(
      GetOrCreateDataPartitionPlan getOrCreateDataPartitionPlan) {
    // Construct empty response
    TDataPartitionTableResp resp = new TDataPartitionTableResp();

    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setStatus(status);
    }

    DataPartitionResp queryResult =
        partitionManager.getOrCreateDataPartition(getOrCreateDataPartitionPlan);
    resp = queryResult.convertToTDataPartitionTableResp();

    if (CONF.isEnablePrintingNewlyCreatedPartition()) {
      printNewCreatedDataPartition(getOrCreateDataPartitionPlan, resp);
    }

    return resp;
  }

  @Override
  public TSStatus dataPartitionTableIntegrityCheck() {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }

    return partitionManager.dataPartitionTableIntegrityCheck();
  }

  @Override
  public TShowRepairDataPartitionTableProgressResp showRepairDataPartitionTableProgress() {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TShowRepairDataPartitionTableProgressResp(
              status, RepairDataPartitionTableProgressState.UNKNOWN.name(), 0.0)
          .setMessage(status.getMessage());
    }

    return partitionManager.showRepairDataPartitionTableProgress();
  }

  private void printNewCreatedDataPartition(
      GetOrCreateDataPartitionPlan getOrCreateDataPartitionPlan, TDataPartitionTableResp resp) {
    final String lineSeparator = System.lineSeparator();
    StringBuilder partitionSlotsMapString = new StringBuilder("{");
    for (Map.Entry<String, Map<TSeriesPartitionSlot, TTimeSlotList>> databaseEntry :
        getOrCreateDataPartitionPlan.getPartitionSlotsMap().entrySet()) {
      String database = databaseEntry.getKey();
      partitionSlotsMapString.append(lineSeparator).append(DATABASE).append(database).append(": {");
      for (Map.Entry<TSeriesPartitionSlot, TTimeSlotList> slotEntry :
          databaseEntry.getValue().entrySet()) {
        partitionSlotsMapString
            .append(lineSeparator)
            .append("\t\t")
            .append(slotEntry.getKey())
            .append(",")
            .append(slotEntry.getValue());
      }
      partitionSlotsMapString.append(lineSeparator).append("\t},");
    }
    partitionSlotsMapString.append(lineSeparator).append("}");

    StringBuilder dataPartitionRespString = new StringBuilder("{");
    dataPartitionRespString
        .append(lineSeparator)
        .append("\tTSStatus=")
        .append(resp.getStatus().getCode())
        .append(",");
    Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        dataPartitionTable = resp.getDataPartitionTable();
    for (Map.Entry<
            String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        databaseEntry : dataPartitionTable.entrySet()) {
      String database = databaseEntry.getKey();
      dataPartitionRespString.append(lineSeparator).append(DATABASE).append(database).append(": {");
      for (Map.Entry<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>
          seriesSlotEntry : databaseEntry.getValue().entrySet()) {
        dataPartitionRespString
            .append(lineSeparator)
            .append("\t\t")
            .append(seriesSlotEntry.getKey())
            .append(": {");
        for (Map.Entry<TTimePartitionSlot, List<TConsensusGroupId>> timeSlotEntry :
            seriesSlotEntry.getValue().entrySet()) {
          dataPartitionRespString
              .append(lineSeparator)
              .append("\t\t\t")
              .append(timeSlotEntry.getKey())
              .append(", ")
              .append(timeSlotEntry.getValue())
              .append(",");
        }
        dataPartitionRespString.append(lineSeparator).append("\t\t},");
      }
      dataPartitionRespString.append(lineSeparator).append("\t}");
    }
    dataPartitionRespString.append(lineSeparator).append("}");

    LOGGER.info(
        ManagerMessages.GET_OR_CREATE_DATA_PARTITION_RESP_LOG,
        lineSeparator,
        partitionSlotsMapString,
        dataPartitionRespString);
  }

  protected TSStatus confirmLeader() {
    return confirmLeader(true);
  }

  TSStatus confirmLeaderWithoutWaiting() {
    return confirmLeader(false);
  }

  private TSStatus confirmLeader(boolean waitForLeaderReady) {
    if (NodeStatus.Removing == CommonDescriptor.getInstance().getConfig().getNodeStatus()) {
      TSStatus status = new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode());
      status.setMessage(ManagerMessages.CONFIGNODE_IS_REMOVING);
      return status;
    }
    // Make sure the consensus layer has been initialized
    if (getConsensusManager() == null) {
      return new TSStatus(TSStatusCode.CONSENSUS_NOT_INITIALIZED.getStatusCode())
          .setMessage(
              ManagerMessages.MESSAGE_CONSENSUSMANAGER_TARGET_CONFIGNODE_NOT_INITIALIZED_4D386066
                  + ManagerMessages
                      .MESSAGE_PLEASE_MAKE_SURE_TARGET_CONFIGNODE_HAS_BEEN_STARTED_SUCCESSFULLY_C78201DC);
    }
    // Procedure recovery replays metadata writes before external load warm-up is complete.
    if (waitForLeaderReady && procedureManager.isProcedureExecutionThread()) {
      return getConsensusManager().confirmLeaderForInternalProcedure();
    }
    return waitForLeaderReady
        ? getConsensusManager().confirmLeader()
        : getConsensusManager().confirmLeaderWithoutWaitingForLeaderReady();
  }

  @Override
  public ClusterManager getClusterManager() {
    return clusterManager;
  }

  @Override
  public NodeManager getNodeManager() {
    return nodeManager;
  }

  @Override
  public ClusterSchemaManager getClusterSchemaManager() {
    return clusterSchemaManager;
  }

  @Override
  public ConsensusManager getConsensusManager() {
    return consensusManager.get();
  }

  @Override
  public PartitionManager getPartitionManager() {
    return partitionManager;
  }

  @Override
  public PermissionManager getPermissionManager() {
    return permissionManager;
  }

  @Override
  public LoadManager getLoadManager() {
    return loadManager;
  }

  @Override
  public TriggerManager getTriggerManager() {
    return triggerManager;
  }

  @Override
  public PipeManager getPipeManager() {
    return pipeManager;
  }

  @Override
  public TTLManager getTTLManager() {
    return ttlManager;
  }

  @Override
  public SubscriptionManager getSubscriptionManager() {
    return subscriptionManager;
  }

  @Override
  public CNAuditLogger getAuditLogger() {
    return auditLogger;
  }

  @Override
  public ExternalServiceManager getExternalServiceManager() {
    return externalServiceManager;
  }

  @Override
  public TDataNodeLocation getRegionLeaderLocation(TConsensusGroupId regionId) {
    Map<TConsensusGroupId, Integer> regionLeaderMap =
        getLoadManager().getLoadCache().getRegionLeaderMap();
    Integer regionLeaderId = regionLeaderMap.get(regionId);
    Map<Integer, TDataNodeLocation> dataNodeMap = getNodeManager().getRegisteredDataNodeLocations();
    return dataNodeMap.get(regionLeaderId);
  }

  @Override
  public TSStatus operatePermission(final AuthorPlan authorPlan) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return permissionManager.operatePermission(authorPlan, false);
    } else {
      return status;
    }
  }

  @Override
  public DataSet queryPermission(final AuthorPlan authorPlan) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return permissionManager.queryPermission(authorPlan);
    } else {
      final PermissionInfoResp dataSet = new PermissionInfoResp();
      dataSet.setStatus(status);
      return dataSet;
    }
  }

  @Override
  public TPermissionInfoResp login(
      final String username, final String password, final boolean useEncryptedPassword) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return permissionManager.login(username, password, useEncryptedPassword);
    } else {
      TPermissionInfoResp resp = AuthUtils.generateEmptyPermissionInfoResp();
      resp.setStatus(status);
      return resp;
    }
  }

  @Override
  public TPermissionInfoResp checkUserPrivileges(String username, PrivilegeUnion union) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return permissionManager.checkUserPrivileges(username, union);
    } else {
      TPermissionInfoResp resp = AuthUtils.generateEmptyPermissionInfoResp();
      resp.setStatus(status);
      return resp;
    }
  }

  public TAuthizedPatternTreeResp fetchAuthizedPatternTree(String username, int permission) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      try {
        return permissionManager.fetchAuthorizedPTree(username, permission);
      } catch (AuthException e) {
        TAuthizedPatternTreeResp resp = new TAuthizedPatternTreeResp();
        status.setCode(e.getCode().getStatusCode()).setMessage(e.getMessage());
        resp.setStatus(status);
        return resp;
      }
    } else {
      TAuthizedPatternTreeResp resp = new TAuthizedPatternTreeResp();
      resp.setStatus(status);
      return resp;
    }
  }

  public TPermissionInfoResp checkRoleOfUser(String username, String rolename) {
    TSStatus status = confirmLeader();
    TPermissionInfoResp resp = new TPermissionInfoResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      try {
        resp = permissionManager.checkRoleOfUser(username, rolename);
      } catch (AuthException e) {
        status.setCode(e.getCode().getStatusCode()).setMessage(e.getMessage());
        resp.setStatus(status);
        return resp;
      }
    } else {
      resp.setStatus(status);
    }
    return resp;
  }

  public TPermissionInfoResp getUser(String userName) {
    TSStatus status = confirmLeader();
    TPermissionInfoResp resp = new TPermissionInfoResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      try {
        resp = permissionManager.getUser(userName);
      } catch (AuthException e) {
        status.setCode(e.getCode().getStatusCode()).setMessage(e.getMessage());
        resp.setStatus(status);
        return resp;
      }
    } else {
      resp.setStatus(status);
    }
    return resp;
  }

  @Override
  public TConfigNodeRegisterResp registerConfigNode(TConfigNodeRegisterReq req) {
    final int ERROR_STATUS_NODE_ID = -1;

    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // Make sure the global configurations are consist
      status = checkConfigNodeGlobalConfig(req);
      if (status == null) {
        status = ClusterNodeStartUtils.confirmConfigNodeRegistration(req, this);
        if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return nodeManager.registerConfigNode(req);
        }
      }
    }

    return new TConfigNodeRegisterResp().setStatus(status).setConfigNodeId(ERROR_STATUS_NODE_ID);
  }

  public TSStatus checkConfigNodeGlobalConfig(TConfigNodeRegisterReq req) {
    TSStatus errorStatus = new TSStatus(TSStatusCode.CONFIGURATION_ERROR.getStatusCode());
    TClusterParameters clusterParameters = req.getClusterParameters();

    if (!clusterParameters
        .getConfigNodeConsensusProtocolClass()
        .equals(CONF.getConfigNodeConsensusProtocolClass())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_CONFIG_NODE_CONSENSUS_PROTOCOL_CLASS_D0F437AF));
    }
    // Normalize the joining ConfigNode's value as well, so a legacy IoTConsensusV2 class name sent
    // by a not-yet-upgraded ConfigNode is not mistaken for a different consensus protocol.
    if (!Objects.equals(
        ConsensusFactory.normalizeConsensusProtocolClass(
            clusterParameters.getDataRegionConsensusProtocolClass()),
        CONF.getDataRegionConsensusProtocolClass())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_DATA_REGION_CONSENSUS_PROTOCOL_CLASS_AB025B20));
    }
    if (!clusterParameters
        .getSchemaRegionConsensusProtocolClass()
        .equals(CONF.getSchemaRegionConsensusProtocolClass())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SCHEMA_REGION_CONSENSUS_PROTOCOL_CLASS_480645EF));
    }

    if (clusterParameters.getSeriesPartitionSlotNum() != CONF.getSeriesSlotNum()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SERIES_SLOT_NUM_115D9BE0));
    }
    if (!clusterParameters
        .getSeriesPartitionExecutorClass()
        .equals(CONF.getSeriesPartitionExecutorClass())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SERIES_PARTITION_EXECUTOR_CLASS_AD1B5C24));
    }

    if (clusterParameters.getTimePartitionInterval() != COMMON_CONF.getTimePartitionInterval()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_TIME_PARTITION_INTERVAL_CE476507));
    }

    if (clusterParameters.getSchemaReplicationFactor() != CONF.getSchemaReplicationFactor()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SCHEMA_REPLICATION_FACTOR_11DB65B5));
    }
    if (clusterParameters.getDataReplicationFactor() != CONF.getDataReplicationFactor()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_DATA_REPLICATION_FACTOR_22465D3B));
    }

    if (clusterParameters.getSchemaRegionPerDataNode() != CONF.getSchemaRegionPerDataNode()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SCHEMA_REGION_PER_DATA_NODE_555F29BC));
    }
    if (clusterParameters.getDataRegionPerDataNode() != CONF.getDataRegionPerDataNode()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_DATA_REGION_PER_DATA_NODE_C183AAD5));
    }

    if (!clusterParameters.getReadConsistencyLevel().equals(CONF.getReadConsistencyLevel())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_READ_CONSISTENCY_LEVEL_B12D8D95));
    }

    if (clusterParameters.getDiskSpaceWarningThreshold()
        != COMMON_CONF.getDiskSpaceWarningThreshold()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_DISK_SPACE_WARNING_THRESHOLD_19635ACA));
    }

    if (!clusterParameters.getTimestampPrecision().equals(COMMON_CONF.getTimestampPrecision())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_TIMESTAMP_PRECISION_9591C9C9));
    }

    if (!clusterParameters.getSchemaEngineMode().equals(COMMON_CONF.getSchemaEngineMode())) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_SCHEMA_ENGINE_MODE_E37ED98C));
    }

    if (clusterParameters.getTagAttributeTotalSize() != COMMON_CONF.getTagAttributeTotalSize()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_TAG_ATTRIBUTE_TOTAL_SIZE_AF658CFE));
    }

    if (clusterParameters.getDatabaseLimitThreshold() != COMMON_CONF.getDatabaseLimitThreshold()) {
      return errorStatus.setMessage(
          String.format(
              ManagerMessages
                  .EXCEPTION_REJECT_REGISTER_PLEASE_ENSURE_THAT_THE_PARAMETER_ARG_IS_CONSISTENT_WITH_THE_SEED_CONFIGNODE_C072CE7C,
              ManagerMessages.MESSAGE_DATABASE_LIMIT_THRESHOLD_45C23274));
    }

    return null;
  }

  @Override
  public TSStatus createPeerForConsensusGroup(List<TConfigNodeLocation> configNodeLocations) {
    final long rpcTimeoutInMS = COMMON_CONF.getCnConnectionTimeoutInMS();
    final long retryIntervalInMS = 1000;

    for (int i = 0; i < rpcTimeoutInMS / retryIntervalInMS; i++) {
      try {
        if (consensusManager.get() == null || !consensusManager.get().isInitialized()) {
          TimeUnit.MILLISECONDS.sleep(retryIntervalInMS);
        } else {
          // When add non Seed-ConfigNode to the ConfigNodeGroup, the parameter should be emptyList
          consensusManager.get().createPeerForConsensusGroup(Collections.emptyList());
          return StatusUtils.OK;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.warn(
            ManagerMessages.UNEXPECTED_INTERRUPTION_DURING_RETRY_CREATING_PEER_FOR_CONSENSUS_GROUP);
      } catch (ConsensusException e) {
        LOGGER.error(ManagerMessages.FAILED_TO_CREATE_PEER_FOR_CONSENSUS_GROUP, e);
        break;
      }
    }
    return StatusUtils.INTERNAL_ERROR;
  }

  @Override
  public TSStatus removeConfigNode(RemoveConfigNodePlan removeConfigNodePlan) {
    TSStatus status = confirmLeader();

    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status = nodeManager.checkConfigNodeBeforeRemove(removeConfigNodePlan);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        procedureManager.removeConfigNode(removeConfigNodePlan);
      }
    }

    return status;
  }

  @Override
  public TSStatus reportConfigNodeShutdown(TConfigNodeLocation configNodeLocation) {
    return reportNodeShutdown(configNodeLocation.getConfigNodeId());
  }

  @Override
  public TSStatus createFunction(TCreateFunctionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? udfManager.createFunction(req)
        : status;
  }

  @Override
  public TSStatus dropFunction(TDropFunctionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? udfManager.dropFunction(
            req.getModel(),
            req.getUdfName(),
            req.isSetIfExistsCondition() && req.isIfExistsCondition())
        : status;
  }

  @Override
  public TGetUDFTableResp getUDFTable(TGetUdfTableReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? udfManager.getUDFTable(req.getModel())
        : new TGetUDFTableResp(status, Collections.emptyList());
  }

  @Override
  public TGetJarInListResp getUDFJar(TGetJarInListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? udfManager.getUDFJar(req)
        : new TGetJarInListResp(status, Collections.emptyList());
  }

  @Override
  public TSStatus createTrigger(TCreateTriggerReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.createTrigger(req)
        : status;
  }

  @Override
  public TSStatus dropTrigger(TDropTriggerReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.dropTrigger(req)
        : status;
  }

  @Override
  public TGetTriggerTableResp getTriggerTable() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.getTriggerTable(false)
        : new TGetTriggerTableResp(status, Collections.emptyList());
  }

  @Override
  public TGetTriggerTableResp getStatefulTriggerTable() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.getTriggerTable(true)
        : new TGetTriggerTableResp(status, Collections.emptyList());
  }

  @Override
  public TGetLocationForTriggerResp getLocationOfStatefulTrigger(String triggerName) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.getLocationOfStatefulTrigger(triggerName)
        : new TGetLocationForTriggerResp(status);
  }

  @Override
  public TGetJarInListResp getTriggerJar(TGetJarInListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? triggerManager.getTriggerJar(req)
        : new TGetJarInListResp(status, Collections.emptyList());
  }

  @Override
  public TSStatus createPipePlugin(TCreatePipePluginReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipePluginCoordinator().createPipePlugin(req)
        : status;
  }

  @Override
  public TSStatus dropPipePlugin(TDropPipePluginReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipePluginCoordinator().dropPipePlugin(req)
        : status;
  }

  @Override
  public TGetPipePluginTableResp getPipePluginTable() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipePluginCoordinator().getPipePluginTable()
        : new TGetPipePluginTableResp(status, Collections.emptyList());
  }

  @Override
  public TGetPipePluginTableResp getPipePluginTableExtended(TShowPipePluginReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipePluginCoordinator().getPipePluginTableExtended(req)
        : new TGetPipePluginTableResp(status, Collections.emptyList());
  }

  @Override
  public TGetJarInListResp getPipePluginJar(TGetJarInListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipePluginCoordinator().getPipePluginJar(req)
        : new TGetJarInListResp(status, Collections.emptyList());
  }

  private TSStatus confirmSubscriptionFeatureAvailability() {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || PipeConfigNodeAgent.isSubscriptionFeatureEnabled()) {
      return status;
    }
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        PipeMessages
            .MESSAGE_SUBSCRIPTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_194CE431);
  }

  private TSStatus confirmPipeDataInsertionAvailability(
      final Map<String, String> sourceAttributes) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || PipeConfigNodeAgent.isPipeDataInsertionEnabled(sourceAttributes)) {
      return status;
    }
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        PipeMessages
            .MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC);
  }

  @Override
  public TSStatus merge() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.merge())
        : status;
  }

  @Override
  public TSStatus flush(final TFlushReq req) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.flush(req))
        : status;
  }

  @Override
  public TSStatus flushOnSpecificDN(
      final TFlushReq req, final Map<Integer, TDataNodeLocation> dataNodeLocationMap) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.flushOnSpecificDN(req, dataNodeLocationMap))
        : status;
  }

  @Override
  public TSStatus clearCache(final Set<Integer> clearCacheOptions) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.clearCache(clearCacheOptions))
        : status;
  }

  static TSStatus validatePivotConfiguration(Map<String, String> configs) {
    // Reject malformed and overflowing limits before modifying the file or broadcasting.
    for (String key : ConfigurationFileUtils.PIVOT_LIMIT_KEYS) {
      String value = configs.get(key);
      if (value == null) {
        continue;
      }
      try {
        ConfigurationFileUtils.parsePivotLimit(key, value);
      } catch (NumberFormatException e) {
        return RpcUtils.getStatus(
            TSStatusCode.EXECUTE_STATEMENT_ERROR,
            String.format(
                ManagerMessages.MESSAGE_INVALID_PIVOT_CONFIGURATION_VALUE_FOR_ARG_ARG_AB194F23,
                key,
                value));
      }
    }
    return null;
  }

  @Override
  public TSStatus setConfiguration(TSetConfigurationReq req) {
    TSStatus invalidPivotConfig = validatePivotConfiguration(req.getConfigs());
    if (invalidPivotConfig != null) {
      return invalidPivotConfig;
    }
    for (String key : WAL_THROTTLE_THRESHOLD_KEYS) {
      String value = req.getConfigs().get(key);
      if (value == null) {
        continue;
      }
      try {
        Long.parseLong(value.trim());
      } catch (NumberFormatException e) {
        return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.toString());
      }
    }
    TSStatus tsStatus = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    int currentNodeId = CONF.getConfigNodeId();
    TSStatus consistentClusterConfigStatus =
        checkConsistentClusterConfigSetConfigurationTarget(req);
    if (consistentClusterConfigStatus != null) {
      return consistentClusterConfigStatus;
    }
    if (currentNodeId != req.getNodeId() && req.getNodeId() != NodeManager.APPLY_CONFIG_LOCALLY) {
      tsStatus = confirmLeader();
      if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return tsStatus;
      }
    }
    if (currentNodeId == req.getNodeId()
        || req.getNodeId() < 0
        || req.getNodeId() == NodeManager.APPLY_CONFIG_LOCALLY) {
      TSStatus regionGroupPolicyStatus = checkRegionGroupPolicyHotReload(req);
      if (regionGroupPolicyStatus != null) {
        return regionGroupPolicyStatus;
      }
      URL url = ConfigNodeDescriptor.getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
      boolean configurationFileFound = (url != null && new File(url.getFile()).exists());
      TrimProperties properties = new TrimProperties();
      properties.putAll(req.getConfigs());

      long previousHeartbeatIntervalInMs = CONF.getHeartbeatIntervalInMs();
      int previousSchemaRegionPerDataNode = CONF.getSchemaRegionPerDataNode();
      int previousDataRegionPerDataNode = CONF.getDataRegionPerDataNode();
      RegionGroupExtensionPolicy previousSchemaRegionGroupExtensionPolicy =
          CONF.getSchemaRegionGroupExtensionPolicy();
      RegionGroupExtensionPolicy previousDataRegionGroupExtensionPolicy =
          CONF.getDataRegionGroupExtensionPolicy();
      boolean wasTopologyProbingEnabled = CONF.isEnableTopologyProbing();
      int previousProcedureCompletedCleanInterval = CONF.getProcedureCompletedCleanInterval();
      int previousProcedureCompletedEvictTTL = CONF.getProcedureCompletedEvictTTL();
      if (configurationFileFound) {
        File file = new File(url.getFile());
        try {
          ConfigurationFileUtils.updateConfiguration(
              file, properties, this::loadHotModifiedProperties);
        } catch (Exception e) {
          tsStatus = RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
        }
      } else {
        String msg =
            ManagerMessages
                .EXCEPTION_UNABLE_TO_FIND_THE_CONFIGURATION_FILE_SOME_MODIFICATIONS_ARE_MADE_ONLY_IN_MEMORY_70BB69F5;
        try {
          loadHotModifiedProperties(properties);
          tsStatus = RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, msg);
        } catch (Exception e) {
          tsStatus = RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
        }
        LOGGER.warn(msg);
      }
      if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return tsStatus;
      }
      handleHeartbeatIntervalHotReload(previousHeartbeatIntervalInMs);
      handleRegionGroupConfigHotReload(
          previousSchemaRegionPerDataNode,
          previousDataRegionPerDataNode,
          previousSchemaRegionGroupExtensionPolicy,
          previousDataRegionGroupExtensionPolicy);
      handleTopologyProbingHotReload(wasTopologyProbingEnabled);
      handleProcedureCleanerHotReload(
          previousProcedureCompletedCleanInterval, previousProcedureCompletedEvictTTL);
      if (currentNodeId == req.getNodeId() || req.getNodeId() == NodeManager.APPLY_CONFIG_LOCALLY) {
        return tsStatus;
      }
    }
    List<TSStatus> statusListOfOtherNodes = nodeManager.setConfiguration(req);
    List<TSStatus> statusList = new ArrayList<>(statusListOfOtherNodes.size() + 1);
    statusList.add(tsStatus);
    statusList.addAll(statusListOfOtherNodes);
    return RpcUtils.squashResponseStatusList(statusList);
  }

  private synchronized void loadHotModifiedProperties(TrimProperties properties)
      throws IOException {
    try {
      ConfigNodeDescriptor.getInstance().loadHotModifiedProps(properties);
    } finally {
      // A later setting can fail after the interval was applied. Keep the scheduler consistent
      // with the effective in-memory value, including retries that keep that value unchanged.
      getProcedureManager()
          .updateTimeseriesDeletionExecutionIntervalMs(
              CONF.getTimeseriesDeletionExecutionIntervalMs());
    }
  }

  private TSStatus checkRegionGroupPolicyHotReload(TSetConfigurationReq req) {
    if (req.getNodeId() == NodeManager.APPLY_CONFIG_LOCALLY
        || (!req.getConfigs().containsKey("schema_region_group_extension_policy")
            && !req.getConfigs().containsKey("data_region_group_extension_policy"))) {
      return null;
    }
    if (!getNodeManager()
        .isConfigNodeVersionConsistentWith(
            new TNodeVersionInfo(IoTDBConstant.VERSION, IoTDBConstant.BUILD_INFO))) {
      return RpcUtils.getStatus(
          TSStatusCode.EXECUTE_STATEMENT_ERROR,
          ConfigNodeMessages
              .EXCEPTION_REGIONGROUP_POLICY_HOT_RELOAD_REQUIRES_IDENTICAL_CONFIGNODE_VERSIONS_AND_BUILDS_FA3BBFEA);
    }
    return null;
  }

  private TSStatus checkConsistentClusterConfigSetConfigurationTarget(TSetConfigurationReq req) {
    if (req.getNodeId() == NodeManager.APPLY_CONFIG_LOCALLY) {
      if (getConsensusManager() != null && !getConsensusManager().isLeader()) {
        return null;
      }
      return RpcUtils.getStatus(
          TSStatusCode.EXECUTE_STATEMENT_ERROR,
          ManagerMessages
              .EXCEPTION_THE_INTERNAL_CONFIGURATION_APPLICATION_TARGET_IS_INVALID_669ED6B7);
    }
    if (req.getNodeId() < 0) {
      return null;
    }
    for (String configKey : req.getConfigs().keySet()) {
      if (ConfigurationFileUtils.parameterNeedKeepConsistentInCluster(configKey)) {
        return RpcUtils.getStatus(
            TSStatusCode.EXECUTE_STATEMENT_ERROR,
            String.format(
                ManagerMessages
                    .EXCEPTION_THE_PARAMETER_ARG_MUST_BE_CONSISTENT_ACROSS_THE_ENTIRE_CLUSTER_AND_CANNOT_BE_SET_ON_A_SPECIFIC_NODE_43EBC6E3,
                Objects.toString(configKey)));
      }
    }
    return null;
  }

  private void handleHeartbeatIntervalHotReload(long previousHeartbeatIntervalInMs) {
    if (previousHeartbeatIntervalInMs == CONF.getHeartbeatIntervalInMs()) {
      return;
    }
    getLoadManager().reloadHeartbeatInterval();
    getRetryFailedTasksThread().reloadHeartbeatInterval();
  }

  private void handleRegionGroupConfigHotReload(
      int previousSchemaRegionPerDataNode,
      int previousDataRegionPerDataNode,
      RegionGroupExtensionPolicy previousSchemaRegionGroupExtensionPolicy,
      RegionGroupExtensionPolicy previousDataRegionGroupExtensionPolicy) {
    if (previousSchemaRegionPerDataNode == CONF.getSchemaRegionPerDataNode()
        && previousDataRegionPerDataNode == CONF.getDataRegionPerDataNode()
        && previousSchemaRegionGroupExtensionPolicy == CONF.getSchemaRegionGroupExtensionPolicy()
        && previousDataRegionGroupExtensionPolicy == CONF.getDataRegionGroupExtensionPolicy()) {
      return;
    }
    if (!getConsensusManager().isLeader()) {
      return;
    }
    // Leaving CUSTOM must replace its stored cap with the resource-derived cap, even when
    // per-node quotas are unchanged. This preserves existing groups and skips types still CUSTOM.
    getClusterSchemaManager().adjustMaxRegionGroupNum();
    if (previousDataRegionGroupExtensionPolicy != RegionGroupExtensionPolicy.PROACTIVE
        && CONF.getDataRegionGroupExtensionPolicy() == RegionGroupExtensionPolicy.PROACTIVE) {
      // Existing groups may already meet the new target, so no creation procedure would rebalance
      // their slot assignments. Refresh the policy table for future time partitions on this leader.
      getClusterSchemaManager()
          .getDatabaseNames(null)
          .forEach(database -> getLoadManager().reBalanceDataPartitionPolicy(database));
    }
  }

  private void handleTopologyProbingHotReload(boolean wasEnabled) {
    boolean isEnabled = CONF.isEnableTopologyProbing();
    if (wasEnabled == isEnabled) {
      return;
    }
    if (isEnabled && getConsensusManager().isLeader()) {
      getLoadManager().startTopologyService();
    } else if (!isEnabled) {
      getLoadManager().stopTopologyService();
    }
  }

  private void handleProcedureCleanerHotReload(int previousCleanInterval, int previousEvictTTL) {
    if (previousCleanInterval == CONF.getProcedureCompletedCleanInterval()
        && previousEvictTTL == CONF.getProcedureCompletedEvictTTL()) {
      return;
    }
    getProcedureManager().updateCompletedProcedureCleaner();
  }

  @Override
  public TSStatus startRepairData() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.startRpairData())
        : status;
  }

  @Override
  public TSStatus stopRepairData() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.stopRepairData())
        : status;
  }

  @Override
  public TSStatus submitLoadConfigurationTask() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.submitLoadConfigurationTask())
        : status;
  }

  @Override
  public TSStatus loadConfiguration() {
    throw new UnsupportedOperationException(ManagerMessages.NOT_IMPLEMENT_YET);
  }

  @Override
  public TShowConfigurationResp showConfiguration(int nodeId) {
    if (ConfigNodeDescriptor.getInstance().getConf().getConfigNodeId() == nodeId) {
      TShowConfigurationResp resp =
          new TShowConfigurationResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS), "");
      try {
        URL propsUrl = ConfigNodeDescriptor.getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
        resp.setContent(ConfigurationFileUtils.readConfigFileContent(propsUrl));
      } catch (Exception e) {
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage()));
      }
      return resp;
    }
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? nodeManager.showConfiguration(nodeId)
        : new TShowConfigurationResp(status, "");
  }

  public TShowAppliedConfigurationsResp showAppliedConfigurations(int nodeId) {
    if (ConfigNodeDescriptor.getInstance().getConf().getConfigNodeId() == nodeId) {
      TShowAppliedConfigurationsResp resp = new TShowAppliedConfigurationsResp();
      resp.setStatus(RpcUtils.SUCCESS_STATUS);
      try {
        resp.setData(ConfigurationFileUtils.getAppliedProperties());
      } catch (Exception e) {
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage()));
      }
      return resp;
    }
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? nodeManager.showAppliedConfigurations(nodeId)
        : new TShowAppliedConfigurationsResp(status);
  }

  @Override
  public TSStatus setSystemStatus(String systemStatus) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? RpcUtils.squashResponseStatusList(nodeManager.setSystemStatus(systemStatus))
        : status;
  }

  @Override
  public TSStatus setDataNodeStatus(TSetDataNodeStatusReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? nodeManager.setDataNodeStatus(req)
        : status;
  }

  @Override
  public TSStatus killQuery(String queryId, int dataNodeId, String allowedUsername) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? nodeManager.killQuery(queryId, dataNodeId, allowedUsername)
        : status;
  }

  @Override
  public TGetDataNodeLocationsResp getReadableDataNodeLocations() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? new TGetDataNodeLocationsResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            nodeManager.filterDataNodeThroughStatus(NodeStatus::isReadable).stream()
                .map(TDataNodeConfiguration::getLocation)
                .collect(Collectors.toList()))
        : new TGetDataNodeLocationsResp(status, Collections.emptyList());
  }

  public Map<Integer, TDataNodeLocation> getReadableDataNodeLocationMap() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? nodeManager.filterDataNodeThroughStatus(NodeStatus::isReadable).stream()
            .map(TDataNodeConfiguration::getLocation)
            .collect(Collectors.toMap(TDataNodeLocation::getDataNodeId, location -> location))
        : Collections.emptyMap();
  }

  @Override
  public TRegionRouteMapResp getLatestRegionRouteMap() {
    return getLatestRegionRouteMap(System::nanoTime);
  }

  TRegionRouteMapResp getLatestRegionRouteMap(LongSupplier nanoTime) {
    final long timeoutNanos =
        TimeUnit.MILLISECONDS.toNanos(
            getLatestRegionRouteMapWaitTimeoutInMs(CONF.getHeartbeatIntervalInMs()));
    final long startNanos = nanoTime.getAsLong();
    while (nanoTime.getAsLong() - startNanos < timeoutNanos) {
      final TSStatus status = confirmLeaderWithoutWaiting();
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return new TRegionRouteMapResp(status);
      }
      final Pair<Long, Map<TConsensusGroupId, TRegionReplicaSet>> snapshot =
          getLoadManager().getRegionPriorityMapSnapshot();
      final long remainingNanos = timeoutNanos - (nanoTime.getAsLong() - startNanos);
      if (remainingNanos <= 0) {
        break;
      }
      if (snapshot != null) {
        final TSStatus currentStatus = confirmLeaderWithoutWaiting();
        if (currentStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return new TRegionRouteMapResp(currentStatus);
        }
        return new TRegionRouteMapResp(currentStatus)
            .setTimestamp(snapshot.getLeft())
            .setRegionRouteMap(snapshot.getRight());
      }
      try {
        waitForRegionRouteMap(remainingNanos);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.warn(
            ManagerMessages.UNEXPECTED_INTERRUPTION_DURING_RETRY_GETTING_LATEST_REGION_ROUTE_MAP);
        return new TRegionRouteMapResp(RpcUtils.getStatus(TSStatusCode.REDIRECTION_RECOMMEND));
      }
    }
    final TSStatus currentStatus = confirmLeaderWithoutWaiting();
    if (currentStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TRegionRouteMapResp(currentStatus);
    }
    return new TRegionRouteMapResp(
        RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP)
            .setMessage(
                ManagerMessages
                    .MESSAGE_THE_CURRENT_CONFIGNODE_LEADER_CANNOT_PROVIDE_THE_REGION_ROUTE_MAP_YET_RETRY_LATER_FA500387));
  }

  void waitForRegionRouteMap(long remainingNanos) throws InterruptedException {
    TimeUnit.NANOSECONDS.sleep(
        Math.min(
            TimeUnit.MILLISECONDS.toNanos(REGION_ROUTE_MAP_RETRY_INTERVAL_IN_MS), remainingNanos));
  }

  static long getLatestRegionRouteMapWaitTimeoutInMs(long heartbeatIntervalInMs) {
    final long heartbeatTimeoutInMs =
        heartbeatIntervalInMs <= 0
            ? 0
            : heartbeatIntervalInMs > Long.MAX_VALUE / 4
                ? Long.MAX_VALUE
                : heartbeatIntervalInMs * 4L;
    return Math.max(
        REGION_ROUTE_MAP_RETRY_INTERVAL_IN_MS,
        Math.min(heartbeatTimeoutInMs, MAX_REGION_ROUTE_MAP_WAIT_TIMEOUT_IN_MS));
  }

  @Override
  public UDFManager getUDFManager() {
    return udfManager;
  }

  @Override
  public RegionInfoListResp showRegion(GetRegionInfoListPlan getRegionInfoListPlan) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return partitionManager.getRegionInfoList(getRegionInfoListPlan);
    } else {
      RegionInfoListResp regionResp = new RegionInfoListResp();
      regionResp.setStatus(status);
      return regionResp;
    }
  }

  @Override
  public TShowAINodesResp showAINodes() {
    TSStatus status = confirmLeader();
    TShowAINodesResp resp = new TShowAINodesResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setAiNodesInfoList(nodeManager.getRegisteredAINodeInfoList())
          .setStatus(StatusUtils.OK);
    } else {
      return resp.setStatus(status);
    }
  }

  @Override
  public TShowDataNodesResp showDataNodes() {
    TSStatus status = confirmLeader();
    TShowDataNodesResp resp = new TShowDataNodesResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setDataNodesInfoList(nodeManager.getRegisteredDataNodeInfoList())
          .setStatus(StatusUtils.OK);
    } else {
      return resp.setStatus(status);
    }
  }

  @Override
  public TShowDataNodes4InformationSchemaResp showDataNodes4InformationSchema() {
    final TSStatus status = confirmLeader();
    final TShowDataNodes4InformationSchemaResp resp = new TShowDataNodes4InformationSchemaResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setDataNodesInfoList(
              nodeManager.getRegisteredDataNodeInfoList4InformationSchema())
          .setStatus(StatusUtils.OK);
    } else {
      return resp.setStatus(status);
    }
  }

  @Override
  public TShowConfigNodesResp showConfigNodes() {
    TSStatus status = confirmLeader();
    TShowConfigNodesResp resp = new TShowConfigNodesResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setConfigNodesInfoList(nodeManager.getRegisteredConfigNodeInfoList())
          .setStatus(StatusUtils.OK);
    } else {
      return resp.setStatus(status);
    }
  }

  @Override
  public TShowConfigNodes4InformationSchemaResp showConfigNodes4InformationSchema() {
    final TSStatus status = confirmLeader();
    final TShowConfigNodes4InformationSchemaResp resp =
        new TShowConfigNodes4InformationSchemaResp();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.setConfigNodesInfoList(
              nodeManager.getRegisteredConfigNodeInfo4InformationSchema())
          .setStatus(StatusUtils.OK);
    } else {
      return resp.setStatus(status);
    }
  }

  @Override
  public TShowDatabaseResp showDatabase(final TGetDatabaseReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final PathPatternTree scope =
          req.getScopePatternTree() == null
              ? SchemaConstant.ALL_MATCH_SCOPE
              : PathPatternTree.deserialize(ByteBuffer.wrap(req.getScopePatternTree()));
      final GetDatabasePlan getDatabasePlan =
          new GetDatabasePlan(
              req.getDatabasePathPattern(),
              scope,
              req.isSetIsTableModel() && req.isIsTableModel(),
              true,
              !req.isSetCanSeeAuditDB() || req.isCanSeeAuditDB());
      return getClusterSchemaManager().showDatabase(getDatabasePlan);
    } else {
      return new TShowDatabaseResp().setStatus(status);
    }
  }

  @Override
  public ProcedureManager getProcedureManager() {
    return procedureManager;
  }

  @Override
  public CQManager getCQManager() {
    return cqManager;
  }

  @Override
  public ClusterQuotaManager getClusterQuotaManager() {
    return clusterQuotaManager;
  }

  @Override
  public RetryFailedTasksThread getRetryFailedTasksThread() {
    return retryFailedTasksThread;
  }

  @Override
  public void addMetrics() {
    MetricService.getInstance().addMetricSet(new NodeMetrics(getNodeManager()));
    MetricService.getInstance().addMetricSet(new PartitionMetrics(this));
    getProcedureManager().addMetrics();
  }

  @Override
  public void removeMetrics() {
    MetricService.getInstance().removeMetricSet(new NodeMetrics(getNodeManager()));
    MetricService.getInstance().removeMetricSet(new PartitionMetrics(this));
    getProcedureManager().removeMetrics();
  }

  @Override
  public TSStatus createSchemaTemplate(TCreateSchemaTemplateReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      CreateSchemaTemplatePlan createSchemaTemplatePlan =
          new CreateSchemaTemplatePlan(req.getSerializedTemplate());
      return clusterSchemaManager.createTemplate(createSchemaTemplatePlan);
    } else {
      return status;
    }
  }

  @Override
  public TGetAllTemplatesResp getAllTemplates() {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return clusterSchemaManager.getAllTemplates();
    } else {
      return new TGetAllTemplatesResp().setStatus(status);
    }
  }

  @Override
  public TGetTemplateResp getTemplate(String req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return clusterSchemaManager.getTemplate(req);
    } else {
      return new TGetTemplateResp().setStatus(status);
    }
  }

  @Override
  public TSStatus setSchemaTemplate(TSetSchemaTemplateReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return procedureManager.setSchemaTemplate(
          req.getQueryId(),
          req.getName(),
          req.getPath(),
          req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe());
    } else {
      return status;
    }
  }

  @Override
  public TGetPathsSetTemplatesResp getPathsSetTemplate(TGetPathsSetTemplatesReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      PathPatternTree scope =
          req.getScopePatternTree() == null
              ? SchemaConstant.ALL_MATCH_SCOPE
              : PathPatternTree.deserialize(ByteBuffer.wrap(req.getScopePatternTree()));
      return clusterSchemaManager.getPathsSetTemplate(req.getTemplateName(), scope);
    } else {
      return new TGetPathsSetTemplatesResp(status);
    }
  }

  @Override
  public TSStatus deactivateSchemaTemplate(final TDeactivateSchemaTemplateReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }

    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));

    final List<PartialPath> patternList = patternTree.getAllPathPatterns();
    final TemplateSetInfoResp templateSetInfoResp =
        clusterSchemaManager.getTemplateSetInfo(patternList);
    if (templateSetInfoResp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return templateSetInfoResp.getStatus();
    }

    Map<PartialPath, List<Template>> templateSetInfo = templateSetInfoResp.getPatternTemplateMap();
    if (templateSetInfo.isEmpty()) {
      return RpcUtils.getStatus(
          TSStatusCode.TEMPLATE_NOT_SET,
          String.format(
              ManagerMessages
                  .EXCEPTION_DEVICE_TEMPLATE_ARG_IS_NOT_SET_ON_ANY_PREFIX_PATH_OF_ARG_C20091F6,
              req.getTemplateName(),
              patternList));
    }

    if (!req.getTemplateName().equals(ONE_LEVEL_PATH_WILDCARD)) {
      final Map<PartialPath, List<Template>> filteredTemplateSetInfo = new HashMap<>();
      for (final Map.Entry<PartialPath, List<Template>> entry : templateSetInfo.entrySet()) {
        for (final Template template : entry.getValue()) {
          if (template.getName().equals(req.getTemplateName())) {
            filteredTemplateSetInfo.put(entry.getKey(), Collections.singletonList(template));
            break;
          }
        }
      }

      if (filteredTemplateSetInfo.isEmpty()) {
        return RpcUtils.getStatus(
            TSStatusCode.TEMPLATE_NOT_SET,
            String.format(
                ManagerMessages
                    .EXCEPTION_DEVICE_TEMPLATE_ARG_IS_NOT_SET_ON_ANY_PREFIX_PATH_OF_ARG_C20091F6,
                req.getTemplateName(),
                patternList));
      }

      templateSetInfo = filteredTemplateSetInfo;
    }

    return procedureManager.deactivateTemplate(
        req.getQueryId(),
        templateSetInfo,
        req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe());
  }

  @Override
  public TSStatus unsetSchemaTemplate(TUnsetSchemaTemplateReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }
    Pair<TSStatus, Template> checkResult =
        clusterSchemaManager.checkIsTemplateSetOnPath(req.getTemplateName(), req.getPath());
    if (checkResult.left.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      try {
        return procedureManager.unsetSchemaTemplate(
            req.getQueryId(),
            checkResult.right,
            new PartialPath(req.getPath()),
            req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe());
      } catch (IllegalPathException e) {
        return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }
    } else {
      return checkResult.left;
    }
  }

  @Override
  public TSStatus dropSchemaTemplate(String templateName) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return clusterSchemaManager.dropSchemaTemplate(templateName);
    } else {
      return status;
    }
  }

  @Override
  public TSStatus alterSchemaTemplate(TAlterSchemaTemplateReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      ByteBuffer buffer = ByteBuffer.wrap(req.getTemplateAlterInfo());
      TemplateAlterOperationType operationType =
          TemplateAlterOperationUtil.parseOperationType(buffer);
      if (operationType.equals(TemplateAlterOperationType.EXTEND_TEMPLATE)) {
        return clusterSchemaManager.extendSchemaTemplate(
            TemplateAlterOperationUtil.parseTemplateExtendInfo(buffer), false);
      }
      return RpcUtils.getStatus(TSStatusCode.UNSUPPORTED_OPERATION);
    } else {
      return status;
    }
  }

  @Override
  public TSStatus alterEncodingCompressor(final TAlterEncodingCompressorReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return procedureManager.alterEncodingCompressor(
          req.getQueryId(),
          PathPatternTree.deserialize(req.pathPatternTree),
          req.getEncoding(),
          req.getCompressor(),
          req.isIfExists(),
          req.isIsGeneratedByPipe(),
          req.isMayAlterAudit());
    } else {
      return status;
    }
  }

  @Override
  public TSStatus deleteTimeSeries(TDeleteTimeSeriesReq req) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.deleteTimeSeries(
            req.getQueryId(),
            PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree())),
            req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe(),
            req.isSetMayDeleteAudit() && req.isMayDeleteAudit())
        : status;
  }

  @Override
  public TSStatus deleteLogicalView(TDeleteLogicalViewReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return procedureManager.deleteLogicalView(req);
    } else {
      return status;
    }
  }

  @Override
  public TSStatus alterLogicalView(final TAlterLogicalViewReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return procedureManager.alterLogicalView(req);
    } else {
      return status;
    }
  }

  @Override
  public TSStatus alterTimeSeriesDataType(final TAlterTimeSeriesReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      switch (AlterTimeSeriesOperationType.getType(req.operationType)) {
        case ALTER_DATA_TYPE:
          return procedureManager.alterTimeSeriesDataType(
              req.getQueryId(),
              (MeasurementPath)
                  PathDeserializeUtil.deserialize(ByteBuffer.wrap(req.getMeasurementPath())),
              req.getOperationType(),
              TSDataType.deserialize(req.updateInfo.get()),
              false);
        default:
          throw new IllegalArgumentException(
              AlterOrDropTableOperationType.getType(req.operationType).toString());
      }
    } else {
      return status;
    }
  }

  @Override
  public TSStatus createPipe(TCreatePipeReq req) {
    TSStatus status = confirmPipeDataInsertionAvailability(req.getExtractorAttributes());
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().createPipe(req)
        : status;
  }

  @Override
  public TSStatus alterPipe(TAlterPipeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().alterPipe(req)
        : status;
  }

  @Override
  public TSStatus startPipe(TStartPipeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().startPipe(req)
        : status;
  }

  @Override
  public TSStatus stopPipe(TStopPipeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().stopPipe(req)
        : status;
  }

  @Override
  public TSStatus dropPipe(TDropPipeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().dropPipe(req)
        : status;
  }

  @Override
  public TShowPipeResp showPipe(TShowPipeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().showPipes(req)
        : new TShowPipeResp().setStatus(status);
  }

  @Override
  public TGetAllPipeInfoResp getAllPipeInfo() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? pipeManager.getPipeTaskCoordinator().getAllPipeInfo()
        : new TGetAllPipeInfoResp(status, Collections.emptyList());
  }

  @Override
  public TSStatus createTopic(TCreateTopicReq req) {
    TSStatus status = confirmSubscriptionFeatureAvailability();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().createTopic(req)
        : status;
  }

  @Override
  public TSStatus alterTopic(TAlterTopicReq req) {
    TSStatus status = confirmSubscriptionFeatureAvailability();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().alterTopic(req)
        : status;
  }

  @Override
  public TSStatus dropTopic(TDropTopicReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().dropTopic(req)
        : status;
  }

  @Override
  public TShowTopicResp showTopic(TShowTopicReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().showTopic(req)
        : new TShowTopicResp().setStatus(status);
  }

  @Override
  public TGetAllTopicInfoResp getAllTopicInfo() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().getAllTopicInfo()
        : new TGetAllTopicInfoResp(status, Collections.emptyList());
  }

  @Override
  public TSStatus createConsumer(TCreateConsumerReq req) {
    TSStatus status = confirmSubscriptionFeatureAvailability();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().createConsumer(req)
        : status;
  }

  @Override
  public TSStatus closeConsumer(TCloseConsumerReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().dropConsumer(req)
        : status;
  }

  @Override
  public TSStatus createSubscription(TSubscribeReq req) {
    TSStatus status = confirmSubscriptionFeatureAvailability();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().createSubscription(req)
        : status;
  }

  @Override
  public TSStatus dropSubscription(TUnsubscribeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().dropSubscription(req)
        : status;
  }

  @Override
  public TSStatus dropSubscriptionById(TDropSubscriptionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().dropSubscription(req)
        : status;
  }

  @Override
  public TShowSubscriptionResp showSubscription(TShowSubscriptionReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TShowSubscriptionResp().setStatus(status);
    }
    final TShowSubscriptionResp response =
        subscriptionManager.getSubscriptionCoordinator().showSubscription(req);
    if (!req.isSetDetails()
        || !req.isDetails()
        || response.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return response;
    }

    final Set<String> visibleSubscriptions = new HashSet<>();
    final Set<String> subscriptionsWithProgress = new HashSet<>();
    if (response.isSetSubscriptionInfoList()) {
      response
          .getSubscriptionInfoList()
          .forEach(
              info ->
                  visibleSubscriptions.add(
                      info.getTopicName() + "\u0000" + info.getConsumerGroupId()));
    }
    final List<TSubscriptionProgressInfo> progressInfoList = new ArrayList<>();
    final Map<String, Set<Integer>> queuesBoundDataNodeIds = new HashMap<>();
    final Map<Integer, TPullCommitProgressResp> dataNodeResponses =
        getProcedureManager().getEnv().pullCommitProgressFromDataNodesBestEffort(true);
    for (final Map.Entry<Integer, TPullCommitProgressResp> dataNodeEntry :
        dataNodeResponses.entrySet()) {
      final TPullCommitProgressResp dataNodeResponse = dataNodeEntry.getValue();
      if (dataNodeResponse.isSetStatus()
          && dataNodeResponse.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && dataNodeResponse.isSetConsensusQueueReadiness()) {
        for (final TConsensusSubscriptionQueueReadiness readiness :
            dataNodeResponse.getConsensusQueueReadiness()) {
          if (readiness.isTableModel() != (req.isSetIsTableModel() && req.isIsTableModel())) {
            continue;
          }
          final String key = readiness.getTopicName() + "\u0000" + readiness.getConsumerGroupId();
          if (visibleSubscriptions.contains(key)) {
            queuesBoundDataNodeIds
                .computeIfAbsent(key, ignored -> new HashSet<>())
                .add(dataNodeEntry.getKey());
          }
        }
      }
      if (!dataNodeResponse.isSetSubscriptionProgress()) {
        continue;
      }
      for (final ByteBuffer serializedSnapshot :
          dataNodeResponse.getSubscriptionProgress().values()) {
        final SubscriptionProgressSnapshot snapshot;
        try {
          snapshot = SubscriptionProgressSnapshot.deserialize(serializedSnapshot);
        } catch (final RuntimeException ignored) {
          // A rolling upgrade may return a snapshot encoded by a different software version.
          continue;
        }
        if (!visibleSubscriptions.contains(
            snapshot.getTopicName() + "\u0000" + snapshot.getConsumerGroupId())) {
          continue;
        }
        subscriptionsWithProgress.add(
            snapshot.getTopicName() + "\u0000" + snapshot.getConsumerGroupId());
        progressInfoList.add(
            new TSubscriptionProgressInfo(
                snapshot.getTopicName(),
                snapshot.getConsumerGroupId(),
                snapshot.getRegionId(),
                dataNodeEntry.getKey(),
                snapshot.isActive(),
                snapshot.isInitialized(),
                snapshot.getStatus(),
                snapshot.getRemainingEventCount(),
                snapshot.getRawWalGap(),
                snapshot.getApproximateLag(),
                snapshot.getInFlightEventCount(),
                snapshot.getPrefetchedEventCount(),
                snapshot.getPendingEventCount(),
                snapshot.getCurrentWalSearchIndex(),
                snapshot.getNextReadSearchIndex(),
                snapshot.getLastProgressTimeMs(),
                snapshot.getLastPollTimeMs(),
                snapshot.getLastConsumerId(),
                snapshot.getSeekGeneration()));
      }
    }
    if (response.isSetSubscriptionInfoList()) {
      response
          .getSubscriptionInfoList()
          .forEach(
              info -> {
                final String key = info.getTopicName() + "\u0000" + info.getConsumerGroupId();
                if (!subscriptionsWithProgress.contains(key)) {
                  progressInfoList.add(
                      new TSubscriptionProgressInfo(
                          info.getTopicName(),
                          info.getConsumerGroupId(),
                          "",
                          -1,
                          false,
                          false,
                          SubscriptionProgressSnapshot.STATUS_NO_QUEUE,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          "",
                          0L));
                }
              });
    }
    final boolean tableModel = req.isSetIsTableModel() && req.isIsTableModel();
    final Set<Integer> registeredDataNodeIds =
        nodeManager.getRegisteredDataNodeLocations().keySet();
    for (final TSubscriptionProgressInfo progressInfo : progressInfoList) {
      progressInfo.setReadyOnDns(
          subscriptionManager
              .getSubscriptionReadyDataNodeTracker()
              .getReadyDataNodeIds(
                  progressInfo.getTopicName(),
                  progressInfo.getConsumerGroupId(),
                  tableModel,
                  registeredDataNodeIds));
      final Set<Integer> queuesBoundIds =
          new TreeSet<>(
              queuesBoundDataNodeIds.getOrDefault(
                  progressInfo.getTopicName() + "\u0000" + progressInfo.getConsumerGroupId(),
                  Collections.emptySet()));
      queuesBoundIds.retainAll(registeredDataNodeIds);
      progressInfo.setQueuesBoundOnDns(new ArrayList<>(queuesBoundIds));
    }
    progressInfoList.sort(
        Comparator.comparing(TSubscriptionProgressInfo::getTopicName)
            .thenComparing(TSubscriptionProgressInfo::getConsumerGroupId)
            .thenComparingInt(TSubscriptionProgressInfo::getDataNodeId)
            .thenComparing(TSubscriptionProgressInfo::getRegionId));
    return response.setSubscriptionProgressList(progressInfoList);
  }

  @Override
  public TGetAllSubscriptionInfoResp getAllSubscriptionInfo() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? subscriptionManager.getSubscriptionCoordinator().getAllSubscriptionInfo()
        : new TGetAllSubscriptionInfoResp(status, Collections.emptyList());
  }

  public TGetCommitProgressResp getCommitProgress(TGetCommitProgressReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TGetCommitProgressResp(status);
    }
    final CommitProgressKeeper keeper =
        subscriptionManager
            .getSubscriptionCoordinator()
            .getSubscriptionInfo()
            .getCommitProgressKeeper();
    return buildCommitProgressResponse(
        keeper.getAllRegionProgress(),
        req.getConsumerGroupId(),
        req.getTopicName(),
        req.getRegionId());
  }

  static TGetCommitProgressResp buildCommitProgressResponse(
      final Map<String, ByteBuffer> allRegionProgress,
      final String consumerGroupId,
      final String topicName,
      final int regionId) {
    final CommitProgressMergeResult mergeResult =
        mergeCommitProgressWithPresence(allRegionProgress, consumerGroupId, topicName, regionId);
    final TGetCommitProgressResp resp =
        new TGetCommitProgressResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    if (mergeResult.hasMatchingProgress) {
      resp.setCommittedRegionProgress(serializeRegionProgress(mergeResult.regionProgress));
    }
    return resp;
  }

  static RegionProgress mergeCommitProgress(
      final Map<String, ByteBuffer> allRegionProgress,
      final String consumerGroupId,
      final String topicName,
      final int regionId) {
    return mergeCommitProgressWithPresence(allRegionProgress, consumerGroupId, topicName, regionId)
        .regionProgress;
  }

  private static CommitProgressMergeResult mergeCommitProgressWithPresence(
      final Map<String, ByteBuffer> allRegionProgress,
      final String consumerGroupId,
      final String topicName,
      final int regionId) {
    final String regionIdString = new DataRegionId(regionId).toString();
    PrefixMergeResult versionedProgress =
        mergeCommitProgressForPrefix(
            allRegionProgress,
            CommitProgressKeeper.generateRegionKeyPrefix(
                consumerGroupId, topicName, regionIdString));
    RegionProgress mergedProgress = versionedProgress.regionProgress;
    final boolean hasVersionedProgress = versionedProgress.hasMatchingProgress;
    boolean hasMatchingProgress = hasVersionedProgress;
    if (!hasVersionedProgress
        || CommitProgressKeeper.isLegacyKeyUnambiguous(
            consumerGroupId, topicName, regionIdString)) {
      final PrefixMergeResult legacyProgress =
          mergeCommitProgressForPrefix(
              allRegionProgress,
              CommitProgressKeeper.generateLegacyRegionKeyPrefix(
                  consumerGroupId, topicName, regionIdString));
      mergedProgress = mergeRegionProgress(mergedProgress, legacyProgress.regionProgress);
      hasMatchingProgress = hasMatchingProgress || legacyProgress.hasMatchingProgress;
    }
    return new CommitProgressMergeResult(mergedProgress, hasMatchingProgress);
  }

  private static final class CommitProgressMergeResult {

    private final RegionProgress regionProgress;
    private final boolean hasMatchingProgress;

    private CommitProgressMergeResult(
        final RegionProgress regionProgress, final boolean hasMatchingProgress) {
      this.regionProgress = regionProgress;
      this.hasMatchingProgress = hasMatchingProgress;
    }
  }

  private static PrefixMergeResult mergeCommitProgressForPrefix(
      final Map<String, ByteBuffer> allRegionProgress, final String keyPrefix) {
    boolean hasMatchingProgress = false;
    RegionProgress mergedProgress = new RegionProgress(Collections.emptyMap());
    for (final Map.Entry<String, ByteBuffer> entry : allRegionProgress.entrySet()) {
      if (!CommitProgressKeeper.isValidDataNodeProgressKey(entry.getKey(), keyPrefix)) {
        continue;
      }
      hasMatchingProgress = true;
      final RegionProgress regionProgress = deserializeRegionProgress(entry.getValue());
      if (Objects.isNull(regionProgress)) {
        continue;
      }
      mergedProgress = mergeRegionProgress(mergedProgress, regionProgress);
    }
    return new PrefixMergeResult(mergedProgress, hasMatchingProgress);
  }

  private static final class PrefixMergeResult {

    private final RegionProgress regionProgress;
    private final boolean hasMatchingProgress;

    private PrefixMergeResult(
        final RegionProgress regionProgress, final boolean hasMatchingProgress) {
      this.regionProgress = regionProgress;
      this.hasMatchingProgress = hasMatchingProgress;
    }
  }

  private static RegionProgress mergeRegionProgress(
      final RegionProgress left, final RegionProgress right) {
    final long leftEpoch = RegionProgress.normalizeSeekEpoch(left.getSeekEpoch());
    final long rightEpoch = RegionProgress.normalizeSeekEpoch(right.getSeekEpoch());
    if (rightEpoch > leftEpoch) {
      return right;
    }
    if (leftEpoch > rightEpoch) {
      return left;
    }
    final Map<WriterId, WriterProgress> merged = new LinkedHashMap<>(left.getWriterPositions());
    for (final Map.Entry<WriterId, WriterProgress> entry : right.getWriterPositions().entrySet()) {
      merged.merge(
          entry.getKey(),
          entry.getValue(),
          (oldProgress, newProgress) ->
              compareWriterProgress(newProgress, oldProgress) > 0 ? newProgress : oldProgress);
    }
    final long seekEpoch =
        left.getSeekEpoch() != RegionProgress.UNKNOWN_SEEK_EPOCH
            ? left.getSeekEpoch()
            : right.getSeekEpoch();
    return new RegionProgress(merged).withSeekEpoch(seekEpoch);
  }

  private static RegionProgress deserializeRegionProgress(final ByteBuffer buffer) {
    if (Objects.isNull(buffer)) {
      return null;
    }
    final ByteBuffer duplicate = buffer.asReadOnlyBuffer();
    duplicate.rewind();
    return RegionProgress.deserialize(duplicate);
  }

  private static ByteBuffer serializeRegionProgress(final RegionProgress regionProgress) {
    try (final PublicBAOS baos = new PublicBAOS();
        final DataOutputStream dos = new DataOutputStream(baos)) {
      regionProgress.serialize(dos);
      return ByteBuffer.wrap(baos.getBuf(), 0, baos.size());
    } catch (final IOException e) {
      throw new RuntimeException(
          ManagerMessages.EXCEPTION_FAILED_SERIALIZE_REGION_PROGRESS_1769D6F1 + regionProgress, e);
    }
  }

  private static int compareWriterProgress(
      final WriterProgress leftProgress, final WriterProgress rightProgress) {
    int cmp = Long.compare(leftProgress.getPhysicalTime(), rightProgress.getPhysicalTime());
    if (cmp != 0) {
      return cmp;
    }
    return Long.compare(leftProgress.getLocalSeq(), rightProgress.getLocalSeq());
  }

  @Override
  public TPipeConfigTransferResp handleTransferConfigPlan(TPipeConfigTransferReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TPipeConfigTransferResp(status);
    }
    TPipeTransferResp result =
        PipeConfigNodeAgent.receiver()
            .receive(
                req.getClientId(),
                req.isAirGap
                    ? new AirGapPseudoTPipeTransferRequest()
                        .setVersion(req.version)
                        .setType(req.type)
                        .setBody(req.body)
                    : new TPipeTransferReq(req.version, req.type, req.body));
    return new TPipeConfigTransferResp(result.status).setBody(result.body);
  }

  @Override
  public TSStatus handleClientExit(String clientId) {
    TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }
    PipeConfigNodeAgent.receiver().handleClientExit(clientId);
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TGetRegionIdResp getRegionId(TGetRegionIdReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? partitionManager.getRegionId(req).convertToRpcGetRegionIdResp()
        : new TGetRegionIdResp(status);
  }

  @Override
  public TGetTimeSlotListResp getTimeSlotList(TGetTimeSlotListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? partitionManager.getTimeSlotList(req).convertToRpcGetTimeSlotListResp()
        : new TGetTimeSlotListResp(status);
  }

  @Override
  public TCountTimeSlotListResp countTimeSlotList(TCountTimeSlotListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? partitionManager.countTimeSlotList(req).convertToRpcCountTimeSlotListResp()
        : new TCountTimeSlotListResp(status);
  }

  @Override
  public TGetSeriesSlotListResp getSeriesSlotList(TGetSeriesSlotListReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? partitionManager.getSeriesSlotList(req).convertToRpcGetSeriesSlotListResp()
        : new TGetSeriesSlotListResp(status);
  }

  @Override
  public TGetRegionGroupsByTimeResp getRegionGroupsByTime(TGetRegionGroupsByTimeReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? partitionManager.getRegionGroupsByTime(req).convertToRpcResp()
        : new TGetRegionGroupsByTimeResp(status);
  }

  @Override
  public TSStatus migrateRegion(TMigrateRegionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.migrateRegion(req)
        : status;
  }

  @Override
  public TSStatus reconstructRegion(TReconstructRegionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.reconstructRegion(req)
        : status;
  }

  @Override
  public TSStatus extendRegion(TExtendRegionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.extendRegions(req)
        : status;
  }

  @Override
  public TSStatus removeRegion(TRemoveRegionReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.removeRegions(req)
        : status;
  }

  @Override
  public TSStatus createCQ(TCreateCQReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? cqManager.createCQ(req)
        : status;
  }

  @Override
  public TSStatus dropCQ(TDropCQReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? cqManager.dropCQ(req)
        : status;
  }

  @Override
  public TShowCQResp showCQ() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? cqManager.showCQ()
        : new TShowCQResp(status, Collections.emptyList());
  }

  @Override
  public TSStatus createExternalService(TCreateExternalServiceReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? externalServiceManager.createService(req)
        : status;
  }

  @Override
  public TSStatus startExternalService(int dataNodeId, String serviceName) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? externalServiceManager.startService(dataNodeId, serviceName)
        : status;
  }

  @Override
  public TSStatus stopExternalService(int dataNodeId, String serviceName) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? externalServiceManager.stopService(dataNodeId, serviceName)
        : status;
  }

  @Override
  public TSStatus dropExternalService(int dataNodeId, String serviceName) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? externalServiceManager.dropService(dataNodeId, serviceName)
        : status;
  }

  @Override
  public TExternalServiceListResp showExternalService(int dataNodeId) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? externalServiceManager.showService(dataNodeId)
        : new TExternalServiceListResp(status, Collections.emptyList());
  }

  /**
   * Get all related schemaRegion which may contains the timeseries matched by given patternTree.
   */
  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedSchemaRegionGroup(
      final PathPatternTree patternTree) {
    return getRelatedSchemaRegionGroup(patternTree, true);
  }

  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedSchemaRegionGroup(
      final PathPatternTree patternTree, boolean needAuditDB) {
    return getRelatedSchemaRegionGroup(
        getSchemaPartition(patternTree, needAuditDB).getSchemaPartitionTable());
  }

  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedSchemaRegionGroup4TableModel(
      final String database) {
    return getRelatedSchemaRegionGroup(
        getSchemaPartition(Collections.singletonMap(database, Collections.emptyList()))
            .getSchemaPartitionTable());
  }

  private Map<TConsensusGroupId, TRegionReplicaSet> getRelatedSchemaRegionGroup(
      final Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable) {
    final List<TRegionReplicaSet> allRegionReplicaSets = getPartitionManager().getAllReplicaSets();
    final Set<TConsensusGroupId> groupIdSet =
        schemaPartitionTable.values().stream()
            .flatMap(m -> m.values().stream())
            .collect(Collectors.toSet());
    final Map<TConsensusGroupId, TRegionReplicaSet> filteredRegionReplicaSets = new HashMap<>();
    for (final TRegionReplicaSet regionReplicaSet : allRegionReplicaSets) {
      if (groupIdSet.contains(regionReplicaSet.getRegionId())) {
        filteredRegionReplicaSets.put(regionReplicaSet.getRegionId(), regionReplicaSet);
      }
    }
    return filteredRegionReplicaSets;
  }

  /**
   * Get all related dataRegion which may contains the data of specific timeseries matched by given
   * patternTree. The audit db is excluded
   */
  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedDataRegionGroup(
      final PathPatternTree patternTree) {
    return getRelatedDataRegionGroup(patternTree, false);
  }

  /**
   * Get all related dataRegion which may contains the data of specific timeseries matched by given
   * patternTree
   */
  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedDataRegionGroup(
      final PathPatternTree patternTree, boolean needAuditDB) {
    return getRelatedDataRegionGroup(
        getSchemaPartition(patternTree, needAuditDB).getSchemaPartitionTable());
  }

  public Map<TConsensusGroupId, TRegionReplicaSet> getRelatedDataRegionGroup4TableModel(
      final String database) {
    return getRelatedDataRegionGroup(
        getSchemaPartition(Collections.singletonMap(database, Collections.emptyList()))
            .getSchemaPartitionTable());
  }

  private Map<TConsensusGroupId, TRegionReplicaSet> getRelatedDataRegionGroup(
      final Map<String, Map<TSeriesPartitionSlot, TConsensusGroupId>> schemaPartitionTable) {
    // Construct request for getting data partition
    final Map<String, Map<TSeriesPartitionSlot, TTimeSlotList>> partitionSlotsMap = new HashMap<>();
    schemaPartitionTable.forEach(
        (key, value) -> {
          Map<TSeriesPartitionSlot, TTimeSlotList> slotListMap = new HashMap<>();
          value
              .keySet()
              .forEach(
                  slot ->
                      slotListMap.put(
                          slot, new TTimeSlotList(Collections.emptyList(), true, true)));
          partitionSlotsMap.put(key, slotListMap);
        });

    // Get all data partitions
    final GetDataPartitionPlan getDataPartitionPlan = new GetDataPartitionPlan(partitionSlotsMap);
    final Map<String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TConsensusGroupId>>>>
        dataPartitionTable = getDataPartition(getDataPartitionPlan).getDataPartitionTable();

    // Get all region replicaset of target data partitions
    final List<TRegionReplicaSet> allRegionReplicaSets = getPartitionManager().getAllReplicaSets();
    final Set<TConsensusGroupId> groupIdSet =
        dataPartitionTable.values().stream()
            .flatMap(
                tSeriesPartitionSlotMapMap ->
                    tSeriesPartitionSlotMapMap.values().stream()
                        .flatMap(
                            tTimePartitionSlotListMap ->
                                tTimePartitionSlotListMap.values().stream()
                                    .flatMap(Collection::stream)))
            .collect(Collectors.toSet());
    final Map<TConsensusGroupId, TRegionReplicaSet> filteredRegionReplicaSets = new HashMap<>();
    for (final TRegionReplicaSet regionReplicaSet : allRegionReplicaSets) {
      if (groupIdSet.contains(regionReplicaSet.getRegionId())) {
        filteredRegionReplicaSets.put(regionReplicaSet.getRegionId(), regionReplicaSet);
      }
    }
    return filteredRegionReplicaSets;
  }

  public TSStatus transfer(List<TDataNodeLocation> newUnknownDataList) {
    Map<Integer, TDataNodeLocation> runningDataNodeLocationMap = new HashMap<>();
    nodeManager
        .filterDataNodeThroughStatus(NodeStatus.Running)
        .forEach(
            dataNodeConfiguration ->
                runningDataNodeLocationMap.put(
                    dataNodeConfiguration.getLocation().getDataNodeId(),
                    dataNodeConfiguration.getLocation()));
    if (runningDataNodeLocationMap.isEmpty()) {
      // No running DataNode, will not transfer and print log
      return new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
    }

    newUnknownDataList.forEach(
        dataNodeLocation -> runningDataNodeLocationMap.remove(dataNodeLocation.getDataNodeId()));

    LOGGER.info(ManagerMessages.START_TRANSFER_OF, newUnknownDataList);
    // Transfer trigger
    TSStatus transferResult =
        triggerManager.transferTrigger(newUnknownDataList, runningDataNodeLocationMap);
    if (transferResult.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAIL_TO_TRANSFER_BECAUSE_WILL_RETRY, transferResult.getMessage());
    }

    return transferResult;
  }

  @Override
  public TSStatus setSpaceQuota(TSetSpaceQuotaReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.setSpaceQuota(req)
        : status;
  }

  public TSpaceQuotaResp showSpaceQuota(List<String> databases) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.showSpaceQuota(databases)
        : new TSpaceQuotaResp(status);
  }

  public TSpaceQuotaResp getSpaceQuota() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.getSpaceQuota()
        : new TSpaceQuotaResp(status);
  }

  public TSStatus setThrottleQuota(TSetThrottleQuotaReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.setThrottleQuota(req)
        : status;
  }

  public TThrottleQuotaResp showThrottleQuota(TShowThrottleReq req) {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.showThrottleQuota(req)
        : new TThrottleQuotaResp(status);
  }

  public TThrottleQuotaResp getThrottleQuota() {
    TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterQuotaManager.getThrottleQuota()
        : new TThrottleQuotaResp(status);
  }

  @Override
  public TSStatus createTable(final ByteBuffer tableInfo) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final Pair<String, TsTable> pair =
          TsTableInternalRPCUtil.deserializeSingleTsTableWithDatabase(tableInfo.array());
      return procedureManager.createTable(pair.left, pair.right);
    } else {
      return status;
    }
  }

  @Override
  public TSStatus createTableView(final TCreateTableViewReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final Pair<String, TsTable> pair =
          TsTableInternalRPCUtil.deserializeSingleTsTableWithDatabase(req.getTableInfo());
      if (clusterSchemaManager
              .getMatchedDatabaseSchemasByPrefix(
                  new PartialPath(
                      Arrays.copyOf(
                          TreeViewSchema.getPrefixPattern(pair.getRight()).getNodes(),
                          TreeViewSchema.getPrefixPattern(pair.getRight()).getNodeLength() - 1)))
              .size()
          > 1) {
        return new TSStatus(TSStatusCode.SEMANTIC_ERROR.getStatusCode())
            .setMessage(
                ManagerMessages.CANNOT_SPECIFY_VIEW_PATTERN_TO_MATCH_MORE_THAN_ONE_TREE_DATABASE);
      }
      return procedureManager.createTableView(pair.left, pair.right, req.isReplace());
    } else {
      return status;
    }
  }

  /** Result of executing a metadata DDL plus whether a procedure was actually submitted. */
  public record MetadataDdlExecutionResult(TSStatus status, boolean procedureSubmitted) {}

  @Override
  public TSStatus alterOrDropTable(final TAlterOrDropTableReq req) {
    final TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return executeAlterOrDropTable(req, null);
    }
    return status;
  }

  /**
   * Executes an alter/drop table operation directly, without confirming leadership, and reports
   * whether the operation submitted or reused a procedure. Any runtime failure is converted into an
   * {@link TSStatusCode#EXECUTE_STATEMENT_ERROR} status; the returned flag still reflects whether a
   * procedure had been submitted before the failure.
   */
  public MetadataDdlExecutionResult executeMetadataAlterOrDropTable(
      final TAlterOrDropTableReq req) {
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();
    try {
      return new MetadataDdlExecutionResult(
          executeAlterOrDropTable(req, tracker), tracker.isSubmitted());
    } catch (final RuntimeException e) {
      LOGGER.error(
          ManagerMessages
              .LOG_METADATA_DDL_EXECUTION_FAILED_FOR_QUERY_ARG_PROCEDURESUBMITTED_ARG_BB51ABBA,
          req.getQueryId(),
          tracker.isSubmitted(),
          e);
      return new MetadataDdlExecutionResult(
          RpcUtils.getStatus(
              TSStatusCode.EXECUTE_STATEMENT_ERROR,
              String.format(
                  ManagerMessages.EXCEPTION_METADATA_DDL_EXECUTION_FAILED_FOR_QUERY_ARG_E4E7C88D,
                  req.getQueryId())),
          tracker.isSubmitted());
    }
  }

  /**
   * Executes the alter/drop table operation after leadership has been confirmed. Procedure-backed
   * branches pass the tracker so callers of {@link #executeMetadataAlterOrDropTable} observe
   * submission accurately.
   */
  private TSStatus executeAlterOrDropTable(
      final TAlterOrDropTableReq req,
      final @Nullable ProcedureManager.ProcedureSubmissionTracker tracker) {
    switch (AlterOrDropTableOperationType.getType(req.operationType)) {
      case ADD_COLUMN:
        return procedureManager.alterTableAddColumn(req, tracker);
      case SET_PROPERTIES:
        return procedureManager.alterTableSetProperties(req, tracker);
      case SET_COLUMN_PROPERTIES:
        return procedureManager.alterTableSetColumnProperties(req, tracker);
      case RENAME_COLUMN:
        return procedureManager.alterTableRenameColumn(req, tracker);
      case DROP_COLUMN:
        return procedureManager.alterTableDropColumn(req, tracker);
      case DROP_TABLE:
        return procedureManager.dropTable(req, tracker);
      case ALTER_COLUMN_DATA_TYPE:
        return procedureManager.alterTableColumnDataType(req, tracker);
      case COMMENT_TABLE:
        return clusterSchemaManager.setTableComment(
            req.getDatabase(),
            req.getTableName(),
            ReadWriteIOUtils.readString(req.updateInfo),
            req.isSetIsView() && req.isIsView(),
            false);
      case COMMENT_COLUMN:
        return clusterSchemaManager.setTableColumnComment(
            req.getDatabase(),
            req.getTableName(),
            ReadWriteIOUtils.readString(req.updateInfo),
            ReadWriteIOUtils.readString(req.updateInfo),
            false);
      case RENAME_TABLE:
        return procedureManager.renameTable(req, tracker);
      default:
        throw new IllegalArgumentException(
            AlterOrDropTableOperationType.getType(req.operationType).toString());
    }
  }

  @Override
  public TAutoSyncViewColumnsResp autoSyncViewColumns(TAutoSyncViewColumnsReq req) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.autoSyncViewColumns(req)
        : new TAutoSyncViewColumnsResp(status);
  }

  @Override
  public TDeleteTableDeviceResp deleteDevice(final TDeleteTableDeviceReq req) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? procedureManager.deleteDevices(req, false)
        : new TDeleteTableDeviceResp(status);
  }

  @Override
  public TShowTableResp showTables(final String database, final boolean isDetails) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterSchemaManager.showTables(database, isDetails)
        : new TShowTableResp(status);
  }

  @Override
  public TShowTable4InformationSchemaResp showTables4InformationSchema() {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterSchemaManager.showTables4InformationSchema()
        : new TShowTable4InformationSchemaResp(status);
  }

  @Override
  public TShowDeleteTimeSeriesProceduresResp showDeleteTimeSeriesProcedures() {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? new TShowDeleteTimeSeriesProceduresResp(status)
            .setProcedureInfoList(procedureManager.getDeleteTimeSeriesProcedures())
        : new TShowDeleteTimeSeriesProceduresResp(status);
  }

  @Override
  public TShowDropTableProceduresResp showDropTableProcedures() {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? new TShowDropTableProceduresResp(status)
            .setDropTableProcedureInfoList(procedureManager.getDropTableProcedures())
        : new TShowDropTableProceduresResp(status);
  }

  @Override
  public TShowDropTableProceduresResp showDropTableColumnProcedures() {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? new TShowDropTableProceduresResp(status)
            .setDropTableProcedureInfoList(procedureManager.getDropTableColumnProcedures())
        : new TShowDropTableProceduresResp(status);
  }

  @Override
  public TDescTableResp describeTable(
      final String database, final String tableName, final boolean isDetails) {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterSchemaManager.describeTable(database, tableName, isDetails)
        : new TDescTableResp(status);
  }

  @Override
  public TDescTable4InformationSchemaResp describeTable4InformationSchema() {
    final TSStatus status = confirmLeader();
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        ? clusterSchemaManager.describeTables4InformationSchema()
        : new TDescTable4InformationSchemaResp(status);
  }

  @Override
  public TFetchTableResp fetchTables(
      final Map<String, Set<String>> fetchTableMap, TableNodeStatus tableNodeStatus) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TFetchTableResp(status);
    }
    switch (tableNodeStatus) {
      case USING:
        fetchTableMap.forEach(
            (key, value) ->
                value.removeIf(
                    table ->
                        procedureManager
                            .checkDuplicateTableTask(key, null, table, null, null, null)
                            .getRight()));
        return clusterSchemaManager.fetchTables(fetchTableMap, EnumSet.of(TableNodeStatus.USING));
      case PRE_DELETE:
        // for get the pre_delete status table, do not need checkDuplicateTableTask,
        // just get the current table, and should find both of using and pre_delete status
        return clusterSchemaManager.fetchTables(
            fetchTableMap, EnumSet.of(TableNodeStatus.USING, TableNodeStatus.PRE_DELETE));
      case PRE_CREATE:
      default:
        throw new UnsupportedOperationException();
    }
  }

  public TDataNodeLeaseRecoveryResp reloadCacheAfterLeaseRecovery() {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TDataNodeLeaseRecoveryResp().setStatus(status);
    }
    return new TDataNodeLeaseRecoveryResp()
        .setStatus(RpcUtils.SUCCESS_STATUS)
        .setTableInfo(clusterSchemaManager.getAllTableInfoForDataNodeActivation());
  }

  @Override
  public TSStatus pushHeartbeat(final int dataNodeId, final TPipeHeartbeatResp resp) {
    final TSStatus status = confirmLeader();
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }
    return pipeManager
        .getPipeRuntimeCoordinator()
        .parseShutdownHeartbeat(
            dataNodeId,
            resp.getPipeMetaList(),
            resp.getPipeCompletedList(),
            resp.getPipeRemainingEventCountList(),
            resp.getPipeRemainingTimeList(),
            resp.getPipeDegradedStatusList(),
            resp.getPipeRecentFailureList(),
            resp.getPipeCompletedDataRegionList());
  }

  @Override
  public DataSet registerAINode(TAINodeRegisterReq req) {
    TSStatus status = confirmLeader();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      status = ClusterNodeStartUtils.confirmAINodeRegistration(req, this);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return nodeManager.registerAINode(req);
      }
    }
    AINodeRegisterResp resp = new AINodeRegisterResp();
    resp.setStatus(status);
    resp.setConfigNodeList(getNodeManager().getRegisteredConfigNodes());
    return resp;
  }

  @TestOnly
  public void setPermissionManager(final PermissionManager permissionManager) {
    this.permissionManager = permissionManager;
  }

  public static class ConfigManagerContext {

    public ClusterInfo clusterInfo;
    public NodeInfo nodeInfo;
    public ClusterSchemaInfo clusterSchemaInfo;
    public PartitionInfo partitionInfo;
    public AuthorInfo authorInfo;
    public ProcedureInfo procedureInfo;
    public UDFInfo udfInfo;
    public TriggerInfo triggerInfo;
    public CQInfo cqInfo;
    public ExternalServiceInfo externalServiceInfo;
    public PipeInfo pipeInfo;
    public SubscriptionInfo subscriptionInfo;
    public QuotaInfo quotaInfo;
    public TTLInfo ttlInfo;

    public List<SnapshotProcessor> getAdditionalInfoList() {
      return Collections.emptyList();
    }
  }
}
