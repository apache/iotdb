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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.common.rpc.thrift.TConfigNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TExternalServiceEntry;
import org.apache.iotdb.common.rpc.thrift.TExternalServiceListResp;
import org.apache.iotdb.common.rpc.thrift.TFlushReq;
import org.apache.iotdb.common.rpc.thrift.TLoadSample;
import org.apache.iotdb.common.rpc.thrift.TNodeLocations;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TSender;
import org.apache.iotdb.common.rpc.thrift.TServiceType;
import org.apache.iotdb.common.rpc.thrift.TSetConfigurationReq;
import org.apache.iotdb.common.rpc.thrift.TSetSpaceQuotaReq;
import org.apache.iotdb.common.rpc.thrift.TSetTTLReq;
import org.apache.iotdb.common.rpc.thrift.TSetThrottleQuotaReq;
import org.apache.iotdb.common.rpc.thrift.TSettleReq;
import org.apache.iotdb.common.rpc.thrift.TShowAppliedConfigurationsResp;
import org.apache.iotdb.common.rpc.thrift.TShowConfigurationResp;
import org.apache.iotdb.common.rpc.thrift.TTestConnectionResp;
import org.apache.iotdb.common.rpc.thrift.TTestConnectionResult;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogFields;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.client.request.AsyncRequestContext;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.concurrent.Await;
import org.apache.iotdb.commons.concurrent.AwaitTimeoutException;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.IoTThreadFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.WrappedThreadPoolExecutor;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.IoTDBConstant.ClientVersion;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.enums.DataPartitionTableGeneratorState;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.partition.DataPartitionTable;
import org.apache.iotdb.commons.partition.DatabaseScopedDataPartitionTable;
import org.apache.iotdb.commons.path.ExtendedPartialPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathDeserializeUtil;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.queryengine.plan.udf.UDFManagementService;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.cache.CacheClearOptions;
import org.apache.iotdb.commons.schema.filter.SchemaFilterFactory;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCType;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.schema.view.ViewType;
import org.apache.iotdb.commons.schema.view.viewExpression.ViewExpression;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.commons.udf.UDFInformation;
import org.apache.iotdb.commons.udf.service.UDFClassLoaderManager;
import org.apache.iotdb.commons.utils.KillPoint.DataNodeKillPoints;
import org.apache.iotdb.commons.utils.KillPoint.KillPoint;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.SerializeUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.common.Peer;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.consensus.exception.ConsensusGroupAlreadyExistException;
import org.apache.iotdb.consensus.exception.ConsensusGroupNotExistException;
import org.apache.iotdb.db.audit.DNAuditLogger;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.auth.LoginLockManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.partition.DataPartitionTableGenerator;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.client.cn.DnToCnInternalServiceAsyncRequestManager;
import org.apache.iotdb.db.protocol.client.cn.DnToCnRequestType;
import org.apache.iotdb.db.protocol.client.dn.DataNodeExternalServiceAsyncRequestManager;
import org.apache.iotdb.db.protocol.client.dn.DataNodeIntraHeartbeatManager;
import org.apache.iotdb.db.protocol.client.dn.DataNodeMPPServiceAsyncRequestManager;
import org.apache.iotdb.db.protocol.client.dn.DnToDnInternalServiceAsyncRequestManager;
import org.apache.iotdb.db.protocol.client.dn.DnToDnRequestType;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.executor.RegionExecutionResult;
import org.apache.iotdb.db.queryengine.execution.executor.RegionReadExecutor;
import org.apache.iotdb.db.queryengine.execution.executor.RegionWriteExecutor;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceFailureInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceState;
import org.apache.iotdb.db.queryengine.execution.operator.schema.source.ISchemaSource;
import org.apache.iotdb.db.queryengine.execution.operator.schema.source.SchemaSourceFactory;
import org.apache.iotdb.db.queryengine.plan.ClusterTopology;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeDevicePathCache;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ISchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.QueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.TestInsertPlanValidator;
import org.apache.iotdb.db.queryengine.plan.expression.Expression;
import org.apache.iotdb.db.queryengine.plan.expression.binary.GreaterEqualExpression;
import org.apache.iotdb.db.queryengine.plan.expression.binary.LessThanExpression;
import org.apache.iotdb.db.queryengine.plan.expression.binary.LogicAndExpression;
import org.apache.iotdb.db.queryengine.plan.expression.leaf.ConstantOperand;
import org.apache.iotdb.db.queryengine.plan.expression.leaf.TimestampOperand;
import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFilePieceNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.AlterEncodingCompressorNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.AlterTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.ConstructSchemaBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.DeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.DeleteTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.PreDeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.RollbackPreDeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.RollbackSchemaBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.AlterLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.ConstructLogicalViewBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.DeleteLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.RollbackLogicalViewBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeEnrichedDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeEnrichedNonWritePlanNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.ConstructTableDevicesBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.DeleteTableDeviceNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.DeleteTableDevicesInBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.RollbackTableDevicesBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableAttributeColumnDropNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableSchemaQueryWriteVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableVariantColumnDropNode;
import org.apache.iotdb.db.queryengine.plan.relational.security.TreeAccessCheckContext;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DeleteDevice;
import org.apache.iotdb.db.queryengine.plan.statement.component.WhereCondition;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.QueryStatement;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.schemaengine.schemaregion.read.req.SchemaRegionReadPlanFactory;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.info.IDeviceSchemaInfo;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.info.ITimeSeriesSchemaInfo;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.reader.ISchemaReader;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.TreeToTableViewCache;
import org.apache.iotdb.db.schemaengine.table.ViewColumnAutoSyncTrigger;
import org.apache.iotdb.db.schemaengine.template.ClusterTemplateManager;
import org.apache.iotdb.db.schemaengine.template.TemplateInternalRPCUpdateType;
import org.apache.iotdb.db.schemaengine.template.TemplateInternalRPCUtil;
import org.apache.iotdb.db.service.DataNode;
import org.apache.iotdb.db.service.DataNode.DataNodeContext;
import org.apache.iotdb.db.service.RegionMigrateService;
import org.apache.iotdb.db.service.externalservice.ExternalServiceManagementService;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.IQueryReadLeaseHandler;
import org.apache.iotdb.db.storageengine.dataregion.QueryReadLeaseHandlers;
import org.apache.iotdb.db.storageengine.dataregion.compaction.repair.RepairTaskStatus;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduleTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.settle.SettleRequestHandler;
import org.apache.iotdb.db.storageengine.dataregion.flush.CompressionRatio;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.SchemaDeletionModProgress;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.rescon.quotas.DataNodeSpaceQuotaManager;
import org.apache.iotdb.db.storageengine.rescon.quotas.DataNodeThrottleQuotaManager;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusRegionRuntimeState;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionSetupHandler;
import org.apache.iotdb.db.subscription.receiver.SubscriptionReceiverV1;
import org.apache.iotdb.db.trigger.executor.TriggerExecutor;
import org.apache.iotdb.db.trigger.executor.TriggerFireResult;
import org.apache.iotdb.db.trigger.service.TriggerManagementService;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.metrics.metricsets.system.SystemMetrics;
import org.apache.iotdb.metrics.type.AutoGauge;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.SystemMetric;
import org.apache.iotdb.mpp.rpc.thrift.IDataNodeRPCService;
import org.apache.iotdb.mpp.rpc.thrift.TActiveTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TAlterEncodingCompressorReq;
import org.apache.iotdb.mpp.rpc.thrift.TAlterTimeSeriesReq;
import org.apache.iotdb.mpp.rpc.thrift.TAlterViewReq;
import org.apache.iotdb.mpp.rpc.thrift.TAttributeUpdateReq;
import org.apache.iotdb.mpp.rpc.thrift.TAuditLogReq;
import org.apache.iotdb.mpp.rpc.thrift.TCancelFragmentInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCancelPlanFragmentReq;
import org.apache.iotdb.mpp.rpc.thrift.TCancelQueryReq;
import org.apache.iotdb.mpp.rpc.thrift.TCancelResp;
import org.apache.iotdb.mpp.rpc.thrift.TCheckSchemaRegionUsingTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TCheckSchemaRegionUsingTemplateResp;
import org.apache.iotdb.mpp.rpc.thrift.TCheckTimeSeriesExistenceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCheckTimeSeriesExistenceResp;
import org.apache.iotdb.mpp.rpc.thrift.TCleanDataNodeCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TConsensusSubscriptionQueueReadiness;
import org.apache.iotdb.mpp.rpc.thrift.TConstructSchemaBlackListReq;
import org.apache.iotdb.mpp.rpc.thrift.TConstructSchemaBlackListWithTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TConstructViewSchemaBlackListReq;
import org.apache.iotdb.mpp.rpc.thrift.TCountPathsUsingTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TCountPathsUsingTemplateResp;
import org.apache.iotdb.mpp.rpc.thrift.TCreateDataRegionReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateFunctionInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreatePeerReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreatePipePluginInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateSchemaRegionReq;
import org.apache.iotdb.mpp.rpc.thrift.TCreateTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatResp;
import org.apache.iotdb.mpp.rpc.thrift.TDeactivateTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteColumnDataReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteDataForDeleteSchemaReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteDataOrDevicesForDropTableReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteTimeSeriesReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteViewSchemaReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeviceViewReq;
import org.apache.iotdb.mpp.rpc.thrift.TDeviceViewResp;
import org.apache.iotdb.mpp.rpc.thrift.TDropFunctionInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TDropPipePluginInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TDropTableModProgress;
import org.apache.iotdb.mpp.rpc.thrift.TDropTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TExecuteCQ;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceInfoReq;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsReq;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;
import org.apache.iotdb.mpp.rpc.thrift.TFetchSchemaBlackListReq;
import org.apache.iotdb.mpp.rpc.thrift.TFetchSchemaBlackListResp;
import org.apache.iotdb.mpp.rpc.thrift.TFireTriggerReq;
import org.apache.iotdb.mpp.rpc.thrift.TFireTriggerResp;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceInfoResp;
import org.apache.iotdb.mpp.rpc.thrift.TGenerateDataPartitionTableHeartbeatResp;
import org.apache.iotdb.mpp.rpc.thrift.TGenerateDataPartitionTableReq;
import org.apache.iotdb.mpp.rpc.thrift.TGenerateDataPartitionTableResp;
import org.apache.iotdb.mpp.rpc.thrift.TGetDataPartitionTableGeneratorProgressResp;
import org.apache.iotdb.mpp.rpc.thrift.TGetDropTableModProgressReq;
import org.apache.iotdb.mpp.rpc.thrift.TGetDropTableModProgressResp;
import org.apache.iotdb.mpp.rpc.thrift.TGetEarliestTimeslotsResp;
import org.apache.iotdb.mpp.rpc.thrift.TInactiveTriggerInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateColumnCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateMatchedSchemaCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidatePermissionCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateTableCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TKillQueryInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TLoadCommandReq;
import org.apache.iotdb.mpp.rpc.thrift.TLoadResp;
import org.apache.iotdb.mpp.rpc.thrift.TMaintainPeerReq;
import org.apache.iotdb.mpp.rpc.thrift.TNotifyRegionMigrationReq;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadResp;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressReq;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaRespExceptionMessage;
import org.apache.iotdb.mpp.rpc.thrift.TPushMultiPipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushMultiTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.mpp.rpc.thrift.TPushSingleConsumerGroupMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSinglePipeMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSingleTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushSubscriptionRuntimeReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaRespExceptionMessage;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicOwnerLeaseReq;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.mpp.rpc.thrift.TRegionLeaderChangeReq;
import org.apache.iotdb.mpp.rpc.thrift.TRegionLeaderChangeResp;
import org.apache.iotdb.mpp.rpc.thrift.TRegionMigrateResult;
import org.apache.iotdb.mpp.rpc.thrift.TRegionRouteReq;
import org.apache.iotdb.mpp.rpc.thrift.TResetPeerListReq;
import org.apache.iotdb.mpp.rpc.thrift.TRollbackSchemaBlackListReq;
import org.apache.iotdb.mpp.rpc.thrift.TRollbackSchemaBlackListWithTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TRollbackViewSchemaBlackListReq;
import org.apache.iotdb.mpp.rpc.thrift.TSchemaFetchRequest;
import org.apache.iotdb.mpp.rpc.thrift.TSchemaFetchResponse;
import org.apache.iotdb.mpp.rpc.thrift.TSendBatchPlanNodeReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendBatchPlanNodeResp;
import org.apache.iotdb.mpp.rpc.thrift.TSendFragmentInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendFragmentInstanceResp;
import org.apache.iotdb.mpp.rpc.thrift.TSendSinglePlanNodeResp;
import org.apache.iotdb.mpp.rpc.thrift.TSubscriptionRuntimeStateEntry;
import org.apache.iotdb.mpp.rpc.thrift.TSyncSubscriptionProgressReq;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceDeletionWithPatternAndFilterReq;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceDeletionWithPatternOrModReq;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceInvalidateCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TTsFilePieceReq;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadResp;
import org.apache.iotdb.mpp.rpc.thrift.TUpdateClusterTopologyReq;
import org.apache.iotdb.mpp.rpc.thrift.TUpdateTableReq;
import org.apache.iotdb.mpp.rpc.thrift.TUpdateTemplateReq;
import org.apache.iotdb.mpp.rpc.thrift.TUpdateTriggerLocationReq;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordReq;
import org.apache.iotdb.trigger.api.enums.FailureStrategy;
import org.apache.iotdb.trigger.api.enums.TriggerEvent;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TIOStreamTransport;
import org.apache.thrift.transport.TTransport;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.NotImplementedException;
import org.apache.tsfile.external.commons.lang3.StringUtils;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.commons.client.request.TestConnectionUtils.testConnectionsImpl;
import static org.apache.iotdb.commons.conf.IoTDBConstant.MULTI_LEVEL_PATH_WILDCARD;
import static org.apache.iotdb.db.queryengine.plan.statement.metadata.AlterTimeSeriesStatement.AlterType.SET_DATA_TYPE;
import static org.apache.iotdb.db.schemaengine.table.ViewColumnAutoSyncTrigger.EXTEND_DEVICE_TEMPLATE_ID_PREFIX;
import static org.apache.iotdb.db.service.RegionMigrateService.REGION_MIGRATE_PROCESS;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onIoTDBException;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onQueryException;

public class DataNodeInternalRPCServiceImpl implements IDataNodeRPCService.Iface {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(DataNodeInternalRPCServiceImpl.class);

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  private static final Coordinator COORDINATOR = Coordinator.getInstance();

  private final IPartitionFetcher partitionFetcher;

  private final ISchemaFetcher schemaFetcher;

  private final SchemaEngine schemaEngine = SchemaEngine.getInstance();
  private final StorageEngine storageEngine = StorageEngine.getInstance();

  private final TableDeviceSchemaCache tableDeviceSchemaCache =
      TableDeviceSchemaCache.getInstance();

  private final DataNodeRegionManager regionManager = DataNodeRegionManager.getInstance();

  private final DataNodeSpaceQuotaManager spaceQuotaManager =
      DataNodeSpaceQuotaManager.getInstance();

  private final DataNodeThrottleQuotaManager throttleQuotaManager =
      DataNodeThrottleQuotaManager.getInstance();

  private final ClusterTopology clusterTopology = ClusterTopology.getInstance();

  private static final long TEST_CONNECTION_TIMEOUT_MS =
      CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
  private static final int TEST_CONNECTION_RETRY_NUM = 1;

  private static final ExecutorService TOPOLOGY_PROBING_EXECUTOR =
      IoTDBThreadPoolFactory.newFixedThreadPool(
          Math.max(1, Runtime.getRuntime().availableProcessors() / 4),
          ThreadName.DATANODE_TOPOLOGY_PROBING.getName());

  private final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();

  private final DataNodeContext dataNodeContext;

  private final SystemMetrics systemMetrics;

  private final ExecutorService schemaExecutor =
      new WrappedThreadPoolExecutor(
          0,
          IoTDBDescriptor.getInstance().getConfig().getSchemaThreadCount(),
          0L,
          TimeUnit.SECONDS,
          new ArrayBlockingQueue<>(
              IoTDBDescriptor.getInstance().getConfig().getSchemaThreadCount()),
          new IoTThreadFactory(ThreadName.SCHEMA_PARALLEL_POOL.getName()),
          ThreadName.SCHEMA_PARALLEL_POOL.getName(),
          new ThreadPoolExecutor.CallerRunsPolicy());

  private static final String SYSTEM = "system";

  public DataNodeInternalRPCServiceImpl(DataNodeContext dataNodeContext) {
    this(dataNodeContext, SystemMetrics.getInstance());
  }

  DataNodeInternalRPCServiceImpl(DataNodeContext dataNodeContext, SystemMetrics systemMetrics) {
    super();
    this.systemMetrics = systemMetrics;
    partitionFetcher = ClusterPartitionFetcher.getInstance();
    schemaFetcher = ClusterSchemaFetcher.getInstance();
    this.dataNodeContext = dataNodeContext;
  }

  private long consensusWaitTimeoutSeconds = 30;

  private TSStatus waitForConsensusStarted() {
    if (dataNodeContext.isAllConsensusStarted()) {
      return null;
    }
    try {
      Await.await()
          .atMost(consensusWaitTimeoutSeconds, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(dataNodeContext::isAllConsensusStarted);
      return null;
    } catch (AwaitTimeoutException e) {
      LOGGER.warn(DataNodeMiscMessages.CONSENSUS_NOT_STARTED, consensusWaitTimeoutSeconds);
      return RpcUtils.getStatus(
          TSStatusCode.CONSENSUS_NOT_INITIALIZED,
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_CONSENSUS_HAS_NOT_BEEN_STARTED_AFTER_ARG_SECONDS_AC8147E7,
              Objects.toString(consensusWaitTimeoutSeconds)));
    }
  }

  @Override
  public TQueryAdmissionToken fetchQueryAdmissionToken(long validityMs) {
    return FragmentInstanceManager.getInstance().fetchQueryAdmissionToken(validityMs);
  }

  @Override
  public TPinQueryReadResp pinQueryRead(TPinQueryReadReq req) {
    if (req == null
        || !req.isSetRegionId()
        || req.getRegionId().getType() != TConsensusGroupType.DataRegion) {
      return new TPinQueryReadResp(RpcUtils.getStatus(TSStatusCode.REGION_NOT_EXIST));
    }
    if (req.getPinId() == null
        || req.getPinId().isEmpty()
        || req.getWaitMs() < SyncDataNodeInternalServiceClient.RENEW_QUERY_READ_PIN
        || req.getTtlMs() <= 0) {
      return new TPinQueryReadResp(RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER));
    }
    DataRegion region = storageEngine.getDataRegion(new DataRegionId(req.getRegionId().getId()));
    if (region == null) {
      return new TPinQueryReadResp(RpcUtils.getStatus(TSStatusCode.REGION_NOT_EXIST));
    }
    IQueryReadLeaseHandler handler = QueryReadLeaseHandlers.getHandler();
    if (handler == null) {
      return new TPinQueryReadResp(
          RpcUtils.getStatus(
              TSStatusCode.UNSUPPORTED_OPERATION,
              DataNodeQueryMessages
                  .EXCEPTION_QUERY_READ_LEASE_IS_NOT_ENABLED_ON_THIS_DATANODE_39385D6D));
    }
    boolean pinned =
        req.getWaitMs() == SyncDataNodeInternalServiceClient.RENEW_QUERY_READ_PIN
            ? handler.renew(region, req.getPinId(), req.getTtlMs())
            : handler.tryPin(region, req.getPinId(), req.getWaitMs(), req.getTtlMs());
    if (pinned) {
      return new TPinQueryReadResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
    }
    return new TPinQueryReadResp(
        RpcUtils.getStatus(
            TSStatusCode.QUERY_TIMEOUT,
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_QUERY_READ_LEASE_TIMED_OUT_FOR_REGION_ARG_WITH_PIN_ARG_3C03684B,
                req.getRegionId().getId(),
                req.getPinId())));
  }

  @Override
  public TUnpinQueryReadResp unpinQueryRead(TUnpinQueryReadReq req) {
    if (req == null
        || !req.isSetRegionId()
        || req.getRegionId().getType() != TConsensusGroupType.DataRegion) {
      return new TUnpinQueryReadResp(RpcUtils.getStatus(TSStatusCode.REGION_NOT_EXIST));
    }
    if (req.getPinId() == null || req.getPinId().isEmpty()) {
      return new TUnpinQueryReadResp(RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER));
    }
    DataRegion region = storageEngine.getDataRegion(new DataRegionId(req.getRegionId().getId()));
    if (region == null) {
      return new TUnpinQueryReadResp(RpcUtils.getStatus(TSStatusCode.REGION_NOT_EXIST));
    }
    IQueryReadLeaseHandler handler = QueryReadLeaseHandlers.getHandler();
    if (handler == null) {
      return new TUnpinQueryReadResp(
          RpcUtils.getStatus(
              TSStatusCode.UNSUPPORTED_OPERATION,
              DataNodeQueryMessages
                  .EXCEPTION_QUERY_READ_LEASE_IS_NOT_ENABLED_ON_THIS_DATANODE_39385D6D));
    }
    handler.unpin(region, req.getPinId());
    return new TUnpinQueryReadResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
  }

  @Override
  public TSendFragmentInstanceResp sendFragmentInstance(final TSendFragmentInstanceReq req) {
    long receivedAtMs = System.currentTimeMillis();
    LOGGER.debug(DataNodeMiscMessages.RECEIVE_FRAGMENT_INSTANCE, req.getConsensusGroupId());

    // Deserialize ConsensusGroupId
    ConsensusGroupId groupId = null;
    if (req.consensusGroupId != null) {
      try {
        groupId = ConsensusGroupId.Factory.createFromTConsensusGroupId(req.getConsensusGroupId());
      } catch (final Exception e) {
        LOGGER.warn(DataNodeMiscMessages.DESERIALIZE_CONSENSUS_GROUP_ID_FAILED, e);
        final TSendFragmentInstanceResp resp = new TSendFragmentInstanceResp(false);
        resp.setMessage(
            DataNodeMiscMessages.DESERIALIZE_CONSENSUS_GROUP_ID_FAILED + e.getMessage());
        return resp;
      }
    }

    // We deserialize here instead of the underlying state machine because parallelism is possible
    // here but not at the underlying state machine
    final FragmentInstanceId fragmentInstanceId;
    try {
      fragmentInstanceId = FragmentInstanceId.deserialize(req.fragmentInstance.body);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.DESERIALIZE_FRAGMENT_INSTANCE_FAILED, e);
      TSendFragmentInstanceResp resp = new TSendFragmentInstanceResp(false);
      resp.setMessage(DataNodeMiscMessages.DESERIALIZE_FRAGMENT_INSTANCE_FAILED + e.getMessage());
      return resp;
    }

    final UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
    final UDFClassLoaderManager.QueryScope queryScope =
        classLoaderManager == null
            ? null
            : classLoaderManager.openQueryScope(fragmentInstanceId.getFullId());
    final FragmentInstance fragmentInstance;
    try {
      fragmentInstance =
          queryScope == null
              ? FragmentInstance.deserializeFrom(fragmentInstanceId, req.fragmentInstance.body)
              : classLoaderManager.withQueryScope(
                  queryScope,
                  () ->
                      FragmentInstance.deserializeFrom(
                          fragmentInstanceId, req.fragmentInstance.body));
      fragmentInstance.attachUDFQueryScope(queryScope);
      if (req.isSetRemainingQueryTimeMs()) {
        fragmentInstance.setQueryDeadlineFromTimeout(receivedAtMs, req.getRemainingQueryTimeMs());
      }
      if (req.isSetQueryAttemptId() && req.isSetAdmissionToken()) {
        fragmentInstance.setQueryAttempt(req.getQueryAttemptId(), req.getAdmissionToken());
      }
    } catch (final Exception e) {
      if (classLoaderManager != null && queryScope != null) {
        classLoaderManager.finalizeUDFQuery(queryScope);
      }
      LOGGER.warn(DataNodeMiscMessages.DESERIALIZE_FRAGMENT_INSTANCE_FAILED, e);
      TSendFragmentInstanceResp resp = new TSendFragmentInstanceResp(false);
      resp.setMessage(DataNodeMiscMessages.DESERIALIZE_FRAGMENT_INSTANCE_FAILED + e.getMessage());
      return resp;
    }

    try {
      RegionExecutionResult executionResult = null;
      if (Objects.nonNull(groupId)) {
        // For schema query, there may be a "write" before "read"
        // the result is not null iff the "write" has failed
        executionResult =
            new TableSchemaQueryWriteVisitor().processFragment(fragmentInstance, groupId);
      }
      if (Objects.isNull(executionResult)) {
        final RegionReadExecutor executor = new RegionReadExecutor();
        executionResult =
            groupId == null
                ? executor.execute(fragmentInstance)
                : executor.execute(groupId, fragmentInstance);
      }

      final TSendFragmentInstanceResp resp = new TSendFragmentInstanceResp();
      resp.setAccepted(executionResult.isAccepted());
      resp.setMessage(executionResult.getMessage());
      resp.setNeedRetry(executionResult.isReadNeedRetry());
      resp.setStatus(executionResult.getStatus());
      return resp;
    } finally {
      fragmentInstance.closeUDFQueryScopeIfPresent();
    }
  }

  @Override
  public TSendBatchPlanNodeResp testInsertPlanNodes(TSendBatchPlanNodeReq req) {
    return TestInsertPlanValidator.validate(req);
  }

  @Override
  public TSendBatchPlanNodeResp sendBatchPlanNode(TSendBatchPlanNodeReq req) {
    List<TSendSinglePlanNodeResp> responses =
        req.getRequests().stream()
            .map(
                request -> {
                  ConsensusGroupId groupId =
                      ConsensusGroupId.Factory.createFromTConsensusGroupId(
                          request.getConsensusGroupId());
                  PlanNode planNode = PlanNodeType.deserialize(request.planNode.body);
                  RegionWriteExecutor executor = new RegionWriteExecutor();
                  TSendSinglePlanNodeResp resp = new TSendSinglePlanNodeResp();
                  RegionExecutionResult executionResult = executor.execute(groupId, planNode);
                  resp.setAccepted(executionResult.isAccepted());
                  resp.setMessage(executionResult.getMessage());
                  resp.setStatus(executionResult.getStatus());
                  return resp;
                })
            .collect(Collectors.toList());
    return new TSendBatchPlanNodeResp(responses);
  }

  @Override
  public TFragmentInstanceInfoResp fetchFragmentInstanceInfo(TFetchFragmentInstanceInfoReq req) {
    FragmentInstanceId instanceId = FragmentInstanceId.fromThrift(req.fragmentInstanceId);
    FragmentInstanceInfo info = FragmentInstanceManager.getInstance().getInstanceInfo(instanceId);
    if (info != null) {
      TFragmentInstanceInfoResp resp = new TFragmentInstanceInfoResp(info.getState().toString());
      resp.setEndTime(info.getEndTime());
      resp.setFailedMessages(ImmutableList.of(info.getMessage()));
      try {
        List<ByteBuffer> failureInfoList = new ArrayList<>();
        for (FragmentInstanceFailureInfo failureInfo : info.getFailureInfoList()) {
          failureInfoList.add(failureInfo.serialize());
        }
        resp.setFailureInfoList(failureInfoList);
        info.getErrorCode().ifPresent(resp::setErrorCode);
        return resp;
      } catch (IOException e) {
        return resp;
      }
    } else {
      return new TFragmentInstanceInfoResp(FragmentInstanceState.NO_SUCH_INSTANCE.toString());
    }
  }

  @Override
  public TCancelResp cancelQuery(TCancelQueryReq req) {
    try (SetThreadName threadName = new SetThreadName(req.getQueryId())) {
      if (req.isSetQueryAttemptId() && req.isSetAdmissionToken()) {
        FragmentInstanceManager.getInstance()
            .closeQueryAttempt(
                new QueryId(req.getQueryId()),
                req.getQueryAttemptId(),
                req.getAdmissionToken(),
                req.hasThrowable);
      }
      List<FragmentInstanceId> taskIds =
          req.getFragmentInstanceIds().stream()
              .map(FragmentInstanceId::fromThrift)
              .collect(Collectors.toList());
      for (FragmentInstanceId taskId : taskIds) {
        FragmentInstanceManager.getInstance().cancelTask(taskId, req.hasThrowable);
      }
      return new TCancelResp(true);
    }
  }

  @Override
  public TCancelResp cancelPlanFragment(TCancelPlanFragmentReq req) {
    throw new NotImplementedException();
  }

  @Override
  public TCancelResp cancelFragmentInstance(TCancelFragmentInstanceReq req) {
    throw new NotImplementedException();
  }

  @Override
  public TSchemaFetchResponse fetchSchema(final TSchemaFetchRequest req) {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getThriftMaxFrameSize() {
    return IoTDBDescriptor.getInstance().getConfig().getThriftMaxFrameSize();
  }

  @Override
  public TLoadResp sendTsFilePieceNode(final TTsFilePieceReq req) {
    if (!req.isSetSliceIndex() || req.sliceIndex == 0) {
      LOGGER.info(DataNodeMiscMessages.RECEIVE_LOAD_NODE, req.uuid);
    }

    final ConsensusGroupId groupId =
        ConsensusGroupId.Factory.createFromTConsensusGroupId(req.consensusGroupId);
    final boolean isSliced =
        req.isSetSliceIndex() || req.isSetSliceCount() || req.isSetOriginBodySize();
    if (isSliced) {
      if (!req.isSetSliceIndex() || !req.isSetSliceCount() || !req.isSetOriginBodySize()) {
        final List<String> missingFields = new ArrayList<>(3);
        if (!req.isSetSliceIndex()) {
          missingFields.add("sliceIndex");
        }
        if (!req.isSetSliceCount()) {
          missingFields.add("sliceCount");
        }
        if (!req.isSetOriginBodySize()) {
          missingFields.add("originBodySize");
        }
        return createTLoadResp(
            RpcUtils.getStatus(
                TSStatusCode.DESERIALIZE_PIECE_OF_TSFILE_ERROR,
                String.format(
                    DataNodeMiscMessages.MESSAGE_MISSING_LOAD_TSFILE_SLICE_METADATA_ARG_DE4333DA,
                    String.join(", ", missingFields))));
      }
      return createTLoadResp(
          StorageEngine.getInstance()
              .writeLoadTsFileNodeSlice(
                  (DataRegionId) groupId,
                  req.body,
                  req.uuid,
                  req.sliceIndex,
                  req.sliceCount,
                  req.originBodySize));
    }

    final LoadTsFilePieceNode pieceNode = (LoadTsFilePieceNode) PlanNodeType.deserialize(req.body);
    if (pieceNode == null) {
      return createTLoadResp(
          new TSStatus(TSStatusCode.DESERIALIZE_PIECE_OF_TSFILE_ERROR.getStatusCode()));
    }
    final TSStatus resultStatus =
        StorageEngine.getInstance()
            .writeLoadTsFileNode((DataRegionId) groupId, pieceNode, req.uuid);

    return createTLoadResp(resultStatus);
  }

  /**
   * The LOAD command protocol (EXECUTE / ROLLBACK of a task identified by its uuid) was replaced by
   * the consensus protocol, which drives a task through BEGIN / PIECE / PREPARE / COMMIT / ABORT.
   * The entry point is kept because it is part of the internal service interface, and a node of an
   * older version may still send a command.
   */
  @Override
  public TLoadResp sendLoadCommand(TLoadCommandReq req) {
    final TSStatus status = new TSStatus();
    status.setCode(TSStatusCode.LOAD_FILE_ERROR.getStatusCode());
    status.setMessage(
        DataNodeMiscMessages
            .MESSAGE_THE_LOAD_COMMAND_PROTOCOL_WAS_REMOVED_LOAD_TRAVELS_THROUGH_CONSENSUS_NOW_0165EE16);
    return createTLoadResp(status);
  }

  @Override
  public TSStatus updateAttribute(final TAttributeUpdateReq req) {
    TableDeviceSchemaFetcher.getInstance().getAttributeGuard().handleAttributeUpdate(req);
    return RpcUtils.SUCCESS_STATUS;
  }

  private TLoadResp createTLoadResp(final TSStatus resultStatus) {
    final boolean isAccepted = RpcUtils.SUCCESS_STATUS.equals(resultStatus);
    final TLoadResp loadResp = new TLoadResp(isAccepted);
    if (!isAccepted) {
      loadResp.setMessage(resultStatus.getMessage());
      loadResp.setStatus(resultStatus);
    }
    return loadResp;
  }

  @Override
  public TSStatus createSchemaRegion(final TCreateSchemaRegionReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    return regionManager.createSchemaRegion(req.getRegionReplicaSet(), req.getStorageGroup());
  }

  @Override
  public TSStatus createDataRegion(TCreateDataRegionReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    return regionManager.createDataRegion(req.getRegionReplicaSet(), req.getStorageGroup());
  }

  @Override
  public TSStatus invalidatePartitionCache(final TInvalidateCacheReq req) {
    ClusterPartitionFetcher.getInstance().invalidAllCache();
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus invalidateLastCache(final String database) {
    TreeDeviceSchemaCacheManager.getInstance().invalidateDatabaseLastCache(database);
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus invalidateSchemaCache(final TInvalidateCacheReq req) {
    DataNodeSchemaLockManager.getInstance().takeWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TREE);
    try {
      TreeDeviceSchemaCacheManager.getInstance().takeWriteLock();
      try {
        final String database = req.getFullPath();
        if (PathUtils.isTableModelDatabase(database)) {
          // clear table related cache
          DataNodeTableCache.getInstance().invalid(database);
        } else {
          ClusterTemplateManager.getInstance().invalid(database);
        }
        tableDeviceSchemaCache.invalidate(database);
        LOGGER.info(DataNodeMiscMessages.SCHEMA_CACHE_INVALIDATED, req.getFullPath());
        return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      } finally {
        TreeDeviceSchemaCacheManager.getInstance().releaseWriteLock();
      }
    } finally {
      DataNodeSchemaLockManager.getInstance()
          .releaseWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TREE);
    }
  }

  @Override
  public TSStatus constructSchemaBlackList(final TConstructSchemaBlackListReq req)
      throws TException {
    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    final AtomicLong preDeletedNum = new AtomicLong(0);
    final TSStatus executionResult =
        executeSchemaBlackListTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              final String database =
                  schemaEngine
                      .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                      .getDatabaseFullPath();
              final PathPatternTree filteredPatternTree =
                  filterPathPatternTree(patternTree, database);
              if (filteredPatternTree.isEmpty()) {
                return new TSStatus(TSStatusCode.ONLY_LOGICAL_VIEW.getStatusCode());
              }
              final RegionWriteExecutor executor = new RegionWriteExecutor();
              final TSStatus status =
                  executor
                      .execute(
                          new SchemaRegionId(consensusGroupId.getId()),
                          new ConstructSchemaBlackListNode(new PlanNodeId(""), filteredPatternTree))
                      .getStatus();
              if (status.code == TSStatusCode.SUCCESS_STATUS.getStatusCode()
                  || status.code == TSStatusCode.ONLY_LOGICAL_VIEW.getStatusCode()) {
                preDeletedNum.getAndAdd(Long.parseLong(status.getMessage()));
              }
              return status;
            });
    executionResult.setMessage(String.valueOf(preDeletedNum.get()));
    return executionResult;
  }

  @Override
  public TSStatus rollbackSchemaBlackList(TRollbackSchemaBlackListReq req) {
    PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          PathPatternTree filteredPatternTree = filterPathPatternTree(patternTree, database);
          if (filteredPatternTree.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }
          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  new RollbackSchemaBlackListNode(new PlanNodeId(""), filteredPatternTree))
              .getStatus();
        });
  }

  @Override
  public TSStatus invalidateMatchedSchemaCache(final TInvalidateMatchedSchemaCacheReq req) {
    final TreeDeviceSchemaCacheManager cache = TreeDeviceSchemaCacheManager.getInstance();
    if (req.needLock || !req.isSetNeedLock()) {
      DataNodeSchemaLockManager.getInstance()
          .takeWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TREE);
    }
    try {
      cache.takeWriteLock();
      try {
        cache.invalidate(PathPatternTree.deserialize(req.pathPatternTree).getAllPathPatterns(true));
      } finally {
        cache.releaseWriteLock();
      }
    } finally {
      if (req.needLock || !req.isSetNeedLock()) {
        DataNodeSchemaLockManager.getInstance()
            .releaseWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TREE);
      }
    }
    return RpcUtils.SUCCESS_STATUS;
  }

  @Override
  public TFetchSchemaBlackListResp fetchSchemaBlackList(TFetchSchemaBlackListReq req) {
    PathPatternTree patternTree = PathPatternTree.deserialize(req.pathPatternTree);
    TFetchSchemaBlackListResp resp = new TFetchSchemaBlackListResp();
    PathPatternTree result = new PathPatternTree();
    for (TConsensusGroupId consensusGroupId : req.getSchemaRegionIdList()) {
      // todo implement as consensus layer read request
      try {
        ISchemaRegion schemaRegion =
            schemaEngine.getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()));
        PathPatternTree filteredPatternTree =
            filterPathPatternTree(patternTree, schemaRegion.getDatabaseFullPath());
        if (filteredPatternTree.isEmpty()) {
          continue;
        }
        for (PartialPath path : schemaRegion.fetchSchemaBlackList(filteredPatternTree)) {
          result.appendFullPath(path);
        }
      } catch (MetadataException e) {
        LOGGER.warn(e.getMessage(), e);
        resp.setStatus(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
        return resp;
      }
    }
    resp.setStatus(RpcUtils.SUCCESS_STATUS);
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    DataOutputStream dataOutputStream = new DataOutputStream(outputStream);
    result.constructTree();
    try {
      result.serialize(dataOutputStream);
    } catch (IOException ignored) {
      // Won't reach here
    }
    resp.setPathPatternTree(outputStream.toByteArray());
    return resp;
  }

  @Override
  public TSStatus deleteDataForDeleteSchema(final TDeleteDataForDeleteSchemaReq req) {
    final List<MeasurementPath> pathList =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()))
            .getAllPathPatterns(true);
    final PlanNodeId planNodeId =
        req.isSetProcedureId() && req.isSetTrackModFileProgress() && req.isTrackModFileProgress()
            ? SchemaDeletionModProgress.deleteTimeSeriesPlanNodeId(req.getProcedureId())
            : new PlanNodeId("");
    return executeInternalSchemaTask(
        req.getDataRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new DataRegionId(consensusGroupId.getId()),
                    // Now the deletion plan may be re-collected here by pipe, resulting multiple
                    // transfer to delete time series plan. Now just ignore.
                    req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe()
                        ? new PipeEnrichedDeleteDataNode(
                            new DeleteDataNode(
                                planNodeId, pathList, Long.MIN_VALUE, Long.MAX_VALUE))
                        : new DeleteDataNode(planNodeId, pathList, Long.MIN_VALUE, Long.MAX_VALUE))
                .getStatus());
  }

  @Override
  public TSStatus deleteTimeSeries(final TDeleteTimeSeriesReq req) throws TException {
    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          PathPatternTree filteredPatternTree = filterPathPatternTree(patternTree, database);
          if (filteredPatternTree.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }
          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe()
                      ? new PipeEnrichedNonWritePlanNode(
                          new DeleteTimeSeriesNode(new PlanNodeId(""), filteredPatternTree))
                      : new DeleteTimeSeriesNode(new PlanNodeId(""), filteredPatternTree))
              .getStatus();
        });
  }

  @Override
  public TSStatus alterEncodingCompressor(final TAlterEncodingCompressorReq req) throws TException {
    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          final String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          final PathPatternTree filteredPatternTree = filterPathPatternTree(patternTree, database);
          if (filteredPatternTree.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }
          final RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  new AlterEncodingCompressorNode(
                      new PlanNodeId(""),
                      filteredPatternTree,
                      req.isIfExists(),
                      SerializeUtils.deserializeEncodingNullable(req.getEncoding()),
                      SerializeUtils.deserializeCompressorNullable(req.getCompressor())))
              .getStatus();
        });
  }

  @Override
  public TSStatus alterTimeSeriesDataType(TAlterTimeSeriesReq req) throws TException {
    final MeasurementPath measurementPath =
        (MeasurementPath)
            PathDeserializeUtil.deserialize(ByteBuffer.wrap(req.getMeasurementPath()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          final String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          final RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  new AlterTimeSeriesNode(
                      new PlanNodeId(""),
                      measurementPath,
                      SET_DATA_TYPE,
                      false,
                      TSDataType.deserialize(req.updateInfo.get())))
              .getStatus();
        });
  }

  @Override
  public TSStatus constructSchemaBlackListWithTemplate(TConstructSchemaBlackListWithTemplateReq req)
      throws TException {
    AtomicInteger preDeactivateTemplateNum = new AtomicInteger(0);
    Map<PartialPath, List<Integer>> templateSetInfo =
        transformTemplateSetInfo(req.getTemplateSetInfo());
    TSStatus executionResult =
        executeInternalSchemaTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              Map<PartialPath, List<Integer>> filteredTemplateSetInfo =
                  filterTemplateSetInfo(templateSetInfo, consensusGroupId);
              if (filteredTemplateSetInfo.isEmpty()) {
                return RpcUtils.SUCCESS_STATUS;
              }

              RegionWriteExecutor executor = new RegionWriteExecutor();
              TSStatus status =
                  executor
                      .execute(
                          new SchemaRegionId(consensusGroupId.getId()),
                          new PreDeactivateTemplateNode(
                              new PlanNodeId(""), filteredTemplateSetInfo))
                      .getStatus();
              if (status.code == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                preDeactivateTemplateNum.getAndAdd(Integer.parseInt(status.getMessage()));
              }
              return status;
            });
    executionResult.setMessage(String.valueOf(preDeactivateTemplateNum.get()));
    return executionResult;
  }

  private Map<PartialPath, List<Integer>> transformTemplateSetInfo(
      Map<String, List<Integer>> rawTemplateSetInfo) {
    Map<PartialPath, List<Integer>> result = new HashMap<>();
    rawTemplateSetInfo.forEach(
        (k, v) -> {
          try {
            result.put(new PartialPath(k), v);
          } catch (IllegalPathException ignored) {
            // Won't reach here
          }
        });
    return result;
  }

  private Map<PartialPath, List<Integer>> filterTemplateSetInfo(
      Map<PartialPath, List<Integer>> templateSetInfo, TConsensusGroupId consensusGroupId) {

    Map<PartialPath, List<Integer>> result = new HashMap<>();
    PartialPath databasePath = getDatabasePath(consensusGroupId);
    if (null != databasePath) {
      PartialPath databasePattern = databasePath.concatNode(MULTI_LEVEL_PATH_WILDCARD);
      templateSetInfo.forEach(
          (k, v) -> {
            if (databasePattern.overlapWith(k) || databasePath.overlapWith(k)) {
              result.put(k, v);
            }
          });
    }
    return result;
  }

  private PartialPath getDatabasePath(TConsensusGroupId consensusGroupId) {
    PartialPath databasePath = null;
    try {
      databasePath =
          new PartialPath(
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath());
    } catch (IllegalPathException ignored) {
      // Won't reach here
    }
    return databasePath;
  }

  @Override
  public TSStatus rollbackSchemaBlackListWithTemplate(TRollbackSchemaBlackListWithTemplateReq req) {
    Map<PartialPath, List<Integer>> templateSetInfo =
        transformTemplateSetInfo(req.getTemplateSetInfo());
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          Map<PartialPath, List<Integer>> filteredTemplateSetInfo =
              filterTemplateSetInfo(templateSetInfo, consensusGroupId);
          if (filteredTemplateSetInfo.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }

          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  new RollbackPreDeactivateTemplateNode(
                      new PlanNodeId(""), filteredTemplateSetInfo))
              .getStatus();
        });
  }

  @Override
  public TSStatus deactivateTemplate(TDeactivateTemplateReq req) throws TException {
    Map<PartialPath, List<Integer>> templateSetInfo =
        transformTemplateSetInfo(req.getTemplateSetInfo());
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          Map<PartialPath, List<Integer>> filteredTemplateSetInfo =
              filterTemplateSetInfo(templateSetInfo, consensusGroupId);
          if (filteredTemplateSetInfo.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }

          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe()
                      ? new PipeEnrichedNonWritePlanNode(
                          new DeactivateTemplateNode(new PlanNodeId(""), filteredTemplateSetInfo))
                      : new DeactivateTemplateNode(new PlanNodeId(""), filteredTemplateSetInfo))
              .getStatus();
        });
  }

  @Override
  public TCountPathsUsingTemplateResp countPathsUsingTemplate(TCountPathsUsingTemplateReq req) {
    PathPatternTree patternTree = PathPatternTree.deserialize(req.patternTree);
    TCountPathsUsingTemplateResp resp = new TCountPathsUsingTemplateResp();
    AtomicLong result = new AtomicLong(0);
    resp.setStatus(
        executeInternalSchemaTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              ReadWriteLock readWriteLock =
                  regionManager.getRegionLock(new SchemaRegionId(consensusGroupId.getId()));
              // Count paths using template for unset template shall block all template activation
              readWriteLock.writeLock().lock();
              try {
                ISchemaRegion schemaRegion =
                    schemaEngine.getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()));
                PathPatternTree filteredPatternTree =
                    filterPathPatternTree(patternTree, schemaRegion.getDatabaseFullPath());
                if (filteredPatternTree.isEmpty()) {
                  return RpcUtils.SUCCESS_STATUS;
                }
                result.getAndAdd(
                    schemaRegion.countPathsUsingTemplate(req.getTemplateId(), filteredPatternTree));
                return RpcUtils.SUCCESS_STATUS;
              } catch (MetadataException e) {
                LOGGER.warn(e.getMessage(), e);
                return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
              } finally {
                readWriteLock.writeLock().unlock();
              }
            }));
    resp.setCount(result.get());
    return resp;
  }

  @Override
  public TCheckSchemaRegionUsingTemplateResp checkSchemaRegionUsingTemplate(
      TCheckSchemaRegionUsingTemplateReq req) {
    TCheckSchemaRegionUsingTemplateResp resp = new TCheckSchemaRegionUsingTemplateResp();
    AtomicBoolean result = new AtomicBoolean(false);
    resp.setStatus(
        executeInternalSchemaTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              ReadWriteLock readWriteLock =
                  regionManager.getRegionLock(new SchemaRegionId(consensusGroupId.getId()));
              readWriteLock.writeLock().lock();
              try {
                ISchemaRegion schemaRegion =
                    schemaEngine.getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()));
                if (schemaRegion.getSchemaRegionStatistics().getTemplateActivatedNumber() > 0) {
                  result.set(true);
                }
                return RpcUtils.SUCCESS_STATUS;
              } finally {
                readWriteLock.writeLock().unlock();
              }
            }));
    resp.setResult(result.get());
    return resp;
  }

  @Override
  public TCheckTimeSeriesExistenceResp checkTimeSeriesExistence(
      final TCheckTimeSeriesExistenceReq req) {
    final PathPatternTree patternTree = PathPatternTree.deserialize(req.patternTree);
    final TCheckTimeSeriesExistenceResp resp = new TCheckTimeSeriesExistenceResp();
    final TSStatus status =
        executeInternalSchemaTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              ReadWriteLock readWriteLock =
                  regionManager.getRegionLock(new SchemaRegionId(consensusGroupId.getId()));
              // Check timeseries existence for set template shall block all timeseries creation
              readWriteLock.writeLock().lock();
              try {
                final ISchemaRegion schemaRegion =
                    schemaEngine.getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()));
                final PathPatternTree filteredPatternTree =
                    filterPathPatternTree(patternTree, schemaRegion.getDatabaseFullPath());
                if (filteredPatternTree.isEmpty()) {
                  return RpcUtils.SUCCESS_STATUS;
                }
                for (final PartialPath pattern : filteredPatternTree.getAllPathPatterns()) {
                  ISchemaSource<ITimeSeriesSchemaInfo> schemaSource =
                      SchemaSourceFactory.getTimeSeriesSchemaCountSource(
                          pattern, false, null, null, SchemaConstant.ALL_MATCH_SCOPE, true, true);
                  try (final ISchemaReader<ITimeSeriesSchemaInfo> schemaReader =
                      schemaSource.getSchemaReader(schemaRegion)) {
                    if (schemaReader.hasNext()) {
                      return RpcUtils.getStatus(TSStatusCode.TIMESERIES_ALREADY_EXIST);
                    }
                  } catch (final Exception e) {
                    LOGGER.warn(e.getMessage(), e);
                    return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
                  }
                }
                return RpcUtils.SUCCESS_STATUS;
              } finally {
                readWriteLock.writeLock().unlock();
              }
            });
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      resp.setStatus(RpcUtils.SUCCESS_STATUS);
      resp.setExists(false);
    } else if (status.getCode() == TSStatusCode.MULTIPLE_ERROR.getStatusCode()) {
      boolean hasFailure = false;
      for (final TSStatus subStatus : status.getSubStatus()) {
        if (subStatus.getCode() == TSStatusCode.TIMESERIES_ALREADY_EXIST.getStatusCode()) {
          resp.setExists(true);
        } else if (subStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          hasFailure = true;
          break;
        }
      }
      if (hasFailure) {
        resp.setStatus(status);
      } else {
        resp.setStatus(RpcUtils.SUCCESS_STATUS);
      }
    } else {
      resp.setStatus(status);
    }
    return resp;
  }

  @Override
  public TSStatus constructViewSchemaBlackList(final TConstructViewSchemaBlackListReq req) {
    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    final AtomicInteger preDeletedNum = new AtomicInteger(0);
    final TSStatus executionResult =
        executeInternalSchemaTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              final String database =
                  schemaEngine
                      .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                      .getDatabaseFullPath();
              final PathPatternTree filteredPatternTree =
                  filterPathPatternTree(patternTree, database);
              if (filteredPatternTree.isEmpty()) {
                return RpcUtils.SUCCESS_STATUS;
              }
              final RegionWriteExecutor executor = new RegionWriteExecutor();
              final TSStatus status =
                  executor
                      .execute(
                          new SchemaRegionId(consensusGroupId.getId()),
                          new ConstructLogicalViewBlackListNode(
                              new PlanNodeId(""), filteredPatternTree))
                      .getStatus();
              if (status.code == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                preDeletedNum.getAndAdd(Integer.parseInt(status.getMessage()));
              }
              return status;
            });
    executionResult.setMessage(String.valueOf(preDeletedNum.get()));
    return executionResult;
  }

  @Override
  public TSStatus rollbackViewSchemaBlackList(final TRollbackViewSchemaBlackListReq req) {
    final PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          final String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          final PathPatternTree filteredPatternTree = filterPathPatternTree(patternTree, database);
          if (filteredPatternTree.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }
          final RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  new RollbackLogicalViewBlackListNode(new PlanNodeId(""), filteredPatternTree))
              .getStatus();
        });
  }

  @Override
  public TSStatus deleteViewSchema(TDeleteViewSchemaReq req) {
    PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    return executeInternalSchemaTask(
        req.getSchemaRegionIdList(),
        consensusGroupId -> {
          String database =
              schemaEngine
                  .getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()))
                  .getDatabaseFullPath();
          PathPatternTree filteredPatternTree = filterPathPatternTree(patternTree, database);
          if (filteredPatternTree.isEmpty()) {
            return RpcUtils.SUCCESS_STATUS;
          }
          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe()
                      ? new PipeEnrichedNonWritePlanNode(
                          new DeleteLogicalViewNode(new PlanNodeId(""), filteredPatternTree))
                      : new DeleteLogicalViewNode(new PlanNodeId(""), filteredPatternTree))
              .getStatus();
        });
  }

  @Override
  public TSStatus alterView(TAlterViewReq req) {
    List<TConsensusGroupId> consensusGroupIdList = req.getSchemaRegionIdList();
    List<ByteBuffer> viewBinaryList = req.getViewBinaryList();
    Map<TConsensusGroupId, Map<PartialPath, ViewExpression>> schemaRegionRequestMap =
        new HashMap<>();
    for (int i = 0; i < consensusGroupIdList.size(); i++) {
      ByteBuffer byteBuffer = viewBinaryList.get(i);
      int size = ReadWriteIOUtils.readInt(byteBuffer);
      Map<PartialPath, ViewExpression> viewMap = new HashMap<>();
      for (int j = 0; j < size; j++) {
        viewMap.put(
            (PartialPath) PathDeserializeUtil.deserialize(byteBuffer),
            ViewExpression.deserialize(byteBuffer));
      }
      schemaRegionRequestMap.put(consensusGroupIdList.get(i), viewMap);
    }
    return executeInternalSchemaTask(
        consensusGroupIdList,
        consensusGroupId -> {
          RegionWriteExecutor executor = new RegionWriteExecutor();
          return executor
              .execute(
                  new SchemaRegionId(consensusGroupId.getId()),
                  req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe()
                      ? new PipeEnrichedNonWritePlanNode(
                          new AlterLogicalViewNode(
                              new PlanNodeId(""), schemaRegionRequestMap.get(consensusGroupId)))
                      : new AlterLogicalViewNode(
                          new PlanNodeId(""), schemaRegionRequestMap.get(consensusGroupId)))
              .getStatus();
        });
  }

  @Override
  public TPushPipeMetaResp pushPipeMeta(final TPushPipeMetaReq req) {
    try {
      final List<TPushPipeMetaRespExceptionMessage> exceptionMessages =
          PipeDataNodeAgent.task()
              .handlePipeMetaChanges(
                  req.getPipeMetas().stream()
                      .map(PipeMeta::deserialize4TaskAgent)
                      .collect(Collectors.toList()));

      if (Objects.isNull(exceptionMessages)) {
        return new TPushPipeMetaResp()
            .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_TIMEOUT.getStatusCode()));
      }
      return exceptionMessages.isEmpty()
          ? new TPushPipeMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
          : new TPushPipeMetaResp()
              .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(exceptionMessages);
    } catch (final Exception e) {
      LOGGER.error(DataNodeMiscMessages.ERROR_PUSHING_PIPE_META, e);
      return new TPushPipeMetaResp()
          .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPushPipeMetaResp pushSinglePipeMeta(final TPushSinglePipeMetaReq req) {
    try {
      final TPushPipeMetaRespExceptionMessage exceptionMessage;
      if (req.isSetPipeNameToDrop()) {
        exceptionMessage = PipeDataNodeAgent.task().handleDropPipe(req.getPipeNameToDrop());
      } else if (req.isSetPipeMeta()) {
        final PipeMeta pipeMeta =
            PipeMeta.deserialize4TaskAgent(ByteBuffer.wrap(req.getPipeMeta()));
        exceptionMessage = PipeDataNodeAgent.task().handleSinglePipeMetaChanges(pipeMeta);
      } else {
        throw new Exception(DataNodeMiscMessages.INVALID_PUSH_SINGLE_PIPE_META_REQ);
      }
      if (exceptionMessage != null) {
        if (exceptionMessage.message != null
            && exceptionMessage.message.contains(PipeMessages.NOT_ENOUGH_MEMORY_FOR_PIPE)) {
          return new TPushPipeMetaResp()
              .setStatus(
                  new TSStatus(TSStatusCode.PIPE_PUSH_META_NOT_ENOUGH_MEMORY.getStatusCode()))
              .setExceptionMessages(Collections.singletonList(exceptionMessage));
        }

        return new TPushPipeMetaResp()
            .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_ERROR.getStatusCode()))
            .setExceptionMessages(Collections.singletonList(exceptionMessage));
      }

      return new TPushPipeMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    } catch (Exception e) {
      LOGGER.error(DataNodeMiscMessages.ERROR_PUSHING_SINGLE_PIPE_META, e);
      return new TPushPipeMetaResp()
          .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPushPipeMetaResp pushMultiPipeMeta(TPushMultiPipeMetaReq req) {
    return PushMultiPipeMetaHelper.pushMultiPipeMeta(
        req,
        new PushMultiPipeMetaHelper.Handler() {
          @Override
          public TPushPipeMetaRespExceptionMessage handleDropPipe(final String pipeName) {
            return PipeDataNodeAgent.task().handleDropPipe(pipeName);
          }

          @Override
          public boolean handlePipeMetaChanges(
              final List<ByteBuffer> pipeMetas,
              final List<TPushPipeMetaRespExceptionMessage> exceptionMessages) {
            final List<TPushPipeMetaRespExceptionMessage> exceptionMessagesFromAgent =
                PipeDataNodeAgent.task()
                    .handleMultiPipeMetaChanges(
                        pipeMetas.stream()
                            .map(PipeMeta::deserialize4TaskAgent)
                            .collect(Collectors.toList()));
            // PipeTaskAgent returns null only when its timed write-lock acquisition fails.
            if (exceptionMessagesFromAgent == null) {
              return false;
            }
            exceptionMessages.addAll(exceptionMessagesFromAgent);
            return true;
          }

          @Override
          public TPushPipeMetaRespExceptionMessage handleSinglePipeMeta(final ByteBuffer pipeMeta) {
            return PipeDataNodeAgent.task()
                .handleSinglePipeMetaChanges(PipeMeta.deserialize4TaskAgent(pipeMeta));
          }
        });
  }

  @Override
  public TPushTopicMetaResp pushTopicMeta(TPushTopicMetaReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    }

    final List<TopicMeta> topicMetas = new ArrayList<>();
    for (ByteBuffer byteBuffer : req.getTopicMetas()) {
      topicMetas.add(TopicMeta.deserialize(byteBuffer));
    }
    try {
      TPushTopicMetaRespExceptionMessage exceptionMessage =
          SubscriptionAgent.topic().handleTopicMetaChanges(topicMetas);

      return exceptionMessage == null
          ? new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
          : new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(Collections.singletonList(exceptionMessage));
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_TOPIC_META, e);
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPushTopicMetaResp pushSingleTopicMeta(TPushSingleTopicMetaReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    }

    try {
      final TPushTopicMetaRespExceptionMessage exceptionMessage;
      if (req.isSetTopicNameToDrop()) {
        exceptionMessage =
            req.isSetIsTableModel()
                ? SubscriptionAgent.topic()
                    .handleDropTopic(req.getTopicNameToDrop(), req.isIsTableModel())
                : SubscriptionAgent.topic().handleDropTopic(req.getTopicNameToDrop());
      } else if (req.isSetTopicMeta()) {
        exceptionMessage =
            SubscriptionAgent.topic()
                .handleSingleTopicMetaChanges(
                    TopicMeta.deserialize(ByteBuffer.wrap(req.getTopicMeta())));
      } else {
        throw new SubscriptionException(
            String.format(DataNodeMiscMessages.INVALID_REQUEST_FROM_CONFIG_NODE_FMT, req));
      }

      return exceptionMessage == null
          ? new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
          : new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(Collections.singletonList(exceptionMessage));
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_SINGLE_TOPIC_META, e);
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPushTopicMetaResp pushMultiTopicMeta(TPushMultiTopicMetaReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    }

    boolean hasException = false;
    // If there is any exception, we use the size of exceptionMessages to record the fail index
    List<TPushTopicMetaRespExceptionMessage> exceptionMessages = new ArrayList<>();
    try {
      if (req.isSetTopicNamesToDrop()) {
        for (String topicNameToDrop : req.getTopicNamesToDrop()) {
          TPushTopicMetaRespExceptionMessage message =
              SubscriptionAgent.topic().handleDropTopic(topicNameToDrop);
          exceptionMessages.add(message);
          if (message != null) {
            // If there is any exception, skip the remaining topics
            hasException = true;
            break;
          }
        }
      } else if (req.isSetTopicMetas()) {
        for (ByteBuffer byteBuffer : req.getTopicMetas()) {
          final TopicMeta topicMeta = TopicMeta.deserialize(byteBuffer);
          TPushTopicMetaRespExceptionMessage message =
              SubscriptionAgent.topic().handleSingleTopicMetaChanges(topicMeta);
          exceptionMessages.add(message);
          if (message != null) {
            // If there is any exception, skip the remaining pipes
            hasException = true;
            break;
          }
        }
      } else {
        throw new Exception(DataNodeMiscMessages.INVALID_PUSH_MULTI_TOPIC_META_REQ);
      }

      return hasException
          ? new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(exceptionMessages)
          : new TPushTopicMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_MULTI_TOPIC_META, e);
      return new TPushTopicMetaResp()
          .setStatus(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()))
          .setExceptionMessages(exceptionMessages);
    }
  }

  @Override
  public TSStatus pushTopicOwnerLease(TPushTopicOwnerLeaseReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    }
    try {
      SubscriptionAgent.topic().handleTopicOwnerLeases(req.getOwnerLeases());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_TOPIC_OWNER_LEASE, e);
      return new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode());
    }
  }

  @Override
  public TPushConsumerGroupMetaResp pushConsumerGroupMeta(TPushConsumerGroupMetaReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPushConsumerGroupMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    }

    final List<ConsumerGroupMeta> consumerGroupMetas = new ArrayList<>();
    for (ByteBuffer byteBuffer : req.getConsumerGroupMetas()) {
      consumerGroupMetas.add(ConsumerGroupMeta.deserialize(byteBuffer));
    }
    try {
      TPushConsumerGroupMetaRespExceptionMessage exceptionMessage =
          SubscriptionAgent.consumer().handleConsumerGroupMetaChanges(consumerGroupMetas);

      return exceptionMessage == null
          ? new TPushConsumerGroupMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
          : new TPushConsumerGroupMetaResp()
              .setStatus(new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(Collections.singletonList(exceptionMessage));
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_CONSUMER_GROUP_META, e);
      return new TPushConsumerGroupMetaResp()
          .setStatus(new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPushConsumerGroupMetaResp pushSingleConsumerGroupMeta(
      TPushSingleConsumerGroupMetaReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPushConsumerGroupMetaResp()
          .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    }

    try {
      final TPushConsumerGroupMetaRespExceptionMessage exceptionMessage;
      if (req.isSetConsumerGroupNameToDrop()) {
        exceptionMessage =
            SubscriptionAgent.consumer().handleDropConsumerGroup(req.getConsumerGroupNameToDrop());
      } else if (req.isSetConsumerGroupMeta()) {
        exceptionMessage =
            SubscriptionAgent.consumer()
                .handleSingleConsumerGroupMetaChanges(
                    ConsumerGroupMeta.deserialize(ByteBuffer.wrap(req.getConsumerGroupMeta())));
      } else {
        throw new SubscriptionException(
            String.format(DataNodeMiscMessages.INVALID_REQUEST_FROM_CONFIG_NODE_FMT, req));
      }

      return exceptionMessage == null
          ? new TPushConsumerGroupMetaResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
          : new TPushConsumerGroupMetaResp()
              .setStatus(new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()))
              .setExceptionMessages(Collections.singletonList(exceptionMessage));
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.ERROR_PUSHING_SINGLE_CONSUMER_GROUP_META, e);
      return new TPushConsumerGroupMetaResp()
          .setStatus(new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()));
    }
  }

  @Override
  public TPullCommitProgressResp pullCommitProgress(TPullCommitProgressReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return new TPullCommitProgressResp(RpcUtils.getStatus(TSStatusCode.UNSUPPORTED_OPERATION))
          .setCommitRegionProgress(Collections.emptyMap())
          .setSubscriptionProgress(Collections.emptyMap());
    }

    try {
      final int dataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
      final Map<String, ByteBuffer> regionProgress =
          SubscriptionAgent.broker().collectAllRegionCommitProgress(dataNodeId);
      final Map<String, ByteBuffer> subscriptionProgress =
          SubscriptionAgent.broker().collectAllProgressSnapshots();
      final TPullCommitProgressResp response =
          new TPullCommitProgressResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
              .setCommitRegionProgress(regionProgress)
              .setSubscriptionProgress(subscriptionProgress);
      if (req.isSetIncludeConsensusQueueReadiness() && req.isIncludeConsensusQueueReadiness()) {
        final List<TConsensusSubscriptionQueueReadiness> consensusQueueReadiness =
            new ArrayList<>();
        for (final ConsensusSubscriptionSetupHandler.QueueReadiness readiness :
            ConsensusSubscriptionSetupHandler.getQueueReadiness()) {
          consensusQueueReadiness.add(
              new TConsensusSubscriptionQueueReadiness(
                  readiness.topicName(), readiness.consumerGroupId(), readiness.tableModel()));
        }
        response.setConsensusQueueReadiness(consensusQueueReadiness);
      }
      return response;
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages.MISC_LOG_ERROR_OCCURRED_WHEN_PULLING_COMMIT_PROGRESS_48C12E4B, e);
      return new TPullCommitProgressResp(
          RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage()));
    }
  }

  @Override
  public TSStatus syncSubscriptionProgress(TSyncSubscriptionProgressReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return RpcUtils.getStatus(TSStatusCode.UNSUPPORTED_OPERATION);
    }

    try {
      SubscriptionAgent.broker()
          .receiveSubscriptionProgress(
              req.getConsumerGroupId(),
              req.getTopicName(),
              req.getRegionId(),
              req.getPhysicalTime(),
              req.getWriterNodeId(),
              req.getLocalSeq());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_RECEIVING_SUBSCRIPTION_PROGRESS_BROADCAST_94B2CF10,
          e);
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
  }

  @Override
  public TSStatus pushSubscriptionRuntime(TPushSubscriptionRuntimeReq req) {
    if (!isSubscriptionFeatureEnabled()) {
      return RpcUtils.getStatus(TSStatusCode.UNSUPPORTED_OPERATION);
    }

    try {
      for (final TSubscriptionRuntimeStateEntry runtimeStateEntry : req.getRuntimeStates()) {
        ConsensusSubscriptionSetupHandler.applyRuntimeState(
            runtimeStateEntry.getRegionId(),
            new ConsensusRegionRuntimeState(
                runtimeStateEntry.getRuntimeVersion(),
                runtimeStateEntry.getPreferredWriterNodeId(),
                runtimeStateEntry.isActive(),
                new LinkedHashSet<>(runtimeStateEntry.getActiveWriterNodeIds())));
      }
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_PUSHING_SUBSCRIPTION_RUNTIME_STATE_D4E71CE3,
          e);
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
  }

  @Override
  public TPipeHeartbeatResp pipeHeartbeat(TPipeHeartbeatReq req) throws TException {
    final TPipeHeartbeatResp resp = new TPipeHeartbeatResp(new ArrayList<>());
    PipeDataNodeAgent.task().collectPipeMetaList(req, resp);
    return resp;
  }

  private TSStatus executeSchemaBlackListTask(
      final List<TConsensusGroupId> consensusGroupIdList,
      final Function<TConsensusGroupId, TSStatus> executeOnOneRegion) {
    return InternalSchemaTaskExecutor.executeSchemaBlackListTask(
        consensusGroupIdList, executeOnOneRegion, schemaExecutor);
  }

  private TSStatus executeInternalSchemaTask(
      final List<TConsensusGroupId> consensusGroupIdList,
      final Function<TConsensusGroupId, TSStatus> executeOnOneRegion) {
    return InternalSchemaTaskExecutor.executeInternalSchemaTask(
        consensusGroupIdList, executeOnOneRegion, schemaExecutor);
  }

  @Override
  public TSStatus executeCQ(TExecuteCQ req) {

    IClientSession session = new InternalClientSession(req.cqId);

    SESSION_MANAGER.registerSession(session);

    String executedSQL = req.queryBody;

    try {
      SESSION_MANAGER.supplySession(
          session,
          AuthorityChecker.getUserId(req.getUsername()).orElse(-1L),
          req.getUsername(),
          ZoneId.of(req.getZoneId()),
          ClientVersion.V_1_0);

      QueryStatement s =
          (QueryStatement) StatementGenerator.createStatement(req.queryBody, session.getZoneId());
      if (s == null) {
        return RpcUtils.getStatus(
            TSStatusCode.SQL_PARSE_ERROR,
            DataNodeMiscMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE);
      }

      // 1. Add time filter in where
      Expression timeFilter =
          new LogicAndExpression(
              new GreaterEqualExpression(
                  new TimestampOperand(),
                  new ConstantOperand(TSDataType.INT64, String.valueOf(req.startTime))),
              new LessThanExpression(
                  new TimestampOperand(),
                  new ConstantOperand(TSDataType.INT64, String.valueOf(req.endTime))));
      if (s.getWhereCondition() != null) {
        s.getWhereCondition()
            .setPredicate(new LogicAndExpression(timeFilter, s.getWhereCondition().getPredicate()));
      } else {
        s.setWhereCondition(new WhereCondition(timeFilter));
      }

      // 2. Add time range in group by time
      if (s.getGroupByTimeComponent() != null) {
        s.getGroupByTimeComponent().setStartTime(req.startTime);
        s.getGroupByTimeComponent().setEndTime(req.endTime);
        s.getGroupByTimeComponent().setLeftCRightO(true);
      }
      executedSQL = String.join(" ", s.constructFormattedSQL().split("\n")).replaceAll(" +", " ");

      // Refresh the owner's READ_DATA scope for each CQ execution.
      TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                      session.getUserId(), session.getUsername(), session.getClientAddress())
                  .setSqlString(executedSQL));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.warn(
            DataNodeMiscMessages.LOG_FAILED_TO_AUTHORIZE_CQ_ARG_FOR_USER_ARG_ARG_B436A81F,
            req.getCqId(),
            req.getUsername(),
            status);
        return status;
      }

      long queryId =
          SESSION_MANAGER.requestQueryId(session, SESSION_MANAGER.requestStatementId(session));
      // Create and cache dataset
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              s,
              queryId,
              SESSION_MANAGER.getSessionInfo(session),
              executedSQL,
              partitionFetcher,
              schemaFetcher,
              req.getTimeout(),
              false,
              false);

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && result.status.code != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        return result.status;
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        if (queryExecution != null) {
          // Consume up all the result
          while (true) {
            Optional<TsBlock> optionalTsBlock = queryExecution.getBatchResult();
            if (!optionalTsBlock.isPresent()) {
              break;
            }
          }
        }
        return result.status;
      }
    } catch (Exception e) {
      return onQueryException(e, "\"" + executedSQL + "\". " + OperationType.EXECUTE_STATEMENT);
    } finally {
      SESSION_MANAGER.closeSession(session, COORDINATOR::cleanupQueryExecution);
      SESSION_MANAGER.removeCurrSession();
    }
  }

  @Override
  public TSStatus setSpaceQuota(TSetSpaceQuotaReq req) throws TException {
    return spaceQuotaManager.setSpaceQuota(req);
  }

  @Override
  public TSStatus setThrottleQuota(TSetThrottleQuotaReq req) throws TException {
    return throttleQuotaManager.setThrottleQuota(req);
  }

  @Override
  public TFetchFragmentInstanceStatisticsResp fetchFragmentInstanceStatistics(
      TFetchFragmentInstanceStatisticsReq req) throws TException {
    FragmentInstanceManager fragmentInstanceManager = FragmentInstanceManager.getInstance();
    TFetchFragmentInstanceStatisticsResp resp;
    try {
      resp =
          fragmentInstanceManager.getFragmentInstanceStatistics(
              FragmentInstanceId.fromThrift(req.getFragmentInstanceId()));
      resp.setStatus(RpcUtils.SUCCESS_STATUS);
    } catch (Exception e) {
      resp = new TFetchFragmentInstanceStatisticsResp();
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.EXPLAIN_ANALYZE_FETCH_ERROR, e.getMessage()));
      LOGGER.error(e.getMessage());
    }
    return resp;
  }

  @Override
  public TSStatus updateTable(final TUpdateTableReq req) {
    switch (TsTableInternalRPCType.getType(req.type)) {
      case PRE_UPDATE_TABLE:
        final Pair<String, TsTable> pair =
            TsTableInternalRPCUtil.deserializeSingleTsTableWithDatabase(req.getTableInfo());
        DataNodeTableCache.getInstance().preUpdateTable(pair.left, pair.right, req.oldName);
        break;
      case ROLLBACK_UPDATE_TABLE:
        DataNodeTableCache.getInstance()
            .rollbackUpdateTable(
                ReadWriteIOUtils.readString(req.tableInfo),
                ReadWriteIOUtils.readString(req.tableInfo),
                req.oldName,
                req.updateTree2TableViewInfo);
        break;
      case COMMIT_UPDATE_TABLE:
        DataNodeTableCache.getInstance()
            .commitUpdateTable(
                ReadWriteIOUtils.readString(req.tableInfo),
                ReadWriteIOUtils.readString(req.tableInfo),
                req.oldName,
                req.updateTree2TableViewInfo);
        break;
      default:
        LOGGER.warn(DataNodeMiscMessages.UNSUPPORTED_TYPE_UPDATING_TABLE, req.type);
        return RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER);
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus invalidateTableCache(final TInvalidateTableCacheReq req) {
    DataNodeSchemaLockManager.getInstance()
        .takeWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    try {
      final String database = PathUtils.unQualifyDatabaseName(req.getDatabase());
      if (req.isSetCleanDataNodeTableCache() && !req.isCleanDataNodeTableCache()) {
        TableDeviceSchemaCache.getInstance()
            .invalidate(database, req.getTableName(), Collections.emptyList());
      } else {
        TableDeviceSchemaCache.getInstance().invalidateAndPreDelete(database, req.getTableName());
      }
      return StatusUtils.OK;
    } finally {
      DataNodeSchemaLockManager.getInstance()
          .releaseWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    }
  }

  @Override
  public TSStatus deleteDataForDropTable(final TDeleteDataOrDevicesForDropTableReq req) {
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new DataRegionId(consensusGroupId.getId()),
                    new RelationalDeleteDataNode(
                        req.isSetProcedureId()
                                && req.isSetTrackModFileProgress()
                                && req.isTrackModFileProgress()
                            ? SchemaDeletionModProgress.dropTablePlanNodeId(req.getProcedureId())
                            : new PlanNodeId(""),
                        new TableDeletionEntry(
                            new DeletionPredicate(req.getTableName()),
                            new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE)),
                        // the request is only sent to associated region
                        null))
                .getStatus());
  }

  @Override
  public TGetDropTableModProgressResp getDropTableModProgress(
      final TGetDropTableModProgressReq req) {
    final boolean clearProgress = req.isSetClearProgress() && req.isClearProgress();
    final Map<Integer, TDropTableModProgress> progress = new HashMap<>();
    for (final TConsensusGroupId regionId : req.getRegionIdList()) {
      final DataRegion region =
          StorageEngine.getInstance().getDataRegion(new DataRegionId(regionId.getId()));
      if (region != null) {
        final TDropTableModProgress regionProgress =
            region.getDropTableModProgress(req.getProcedureId(), clearProgress);
        // Regions in the same deletion request execute sequentially. Report zero written and
        // an unknown total until this region starts, so other regions' live counts are visible.
        if (regionProgress != null) {
          progress.put(regionId.getId(), regionProgress);
        } else if (!clearProgress) {
          progress.put(regionId.getId(), new TDropTableModProgress(0));
        }
      }
    }
    return new TGetDropTableModProgressResp(StatusUtils.OK).setRegionProgress(progress);
  }

  @Override
  public TSStatus deleteDevicesForDropTable(final TDeleteDataOrDevicesForDropTableReq req) {
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new SchemaRegionId(consensusGroupId.getId()),
                    new DeleteTableDeviceNode(new PlanNodeId(""), req.getTableName()))
                .getStatus());
  }

  @Override
  public TSStatus constructTableDeviceBlackList(
      final TTableDeviceDeletionWithPatternAndFilterReq req) {
    final AtomicLong preDeletedNum = new AtomicLong(0);
    final TSStatus executionResult =
        executeSchemaBlackListTask(
            req.getSchemaRegionIdList(),
            consensusGroupId -> {
              final TSStatus status =
                  new RegionWriteExecutor()
                      .execute(
                          new SchemaRegionId(consensusGroupId.getId()),
                          new ConstructTableDevicesBlackListNode(
                              new PlanNodeId(""),
                              req.getTableName(),
                              req.getPatternInfo(),
                              req.getFilterInfo()))
                      .getStatus();
              if (status.code == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                preDeletedNum.getAndAdd(Long.parseLong(status.getMessage()));
              }
              return status;
            });
    executionResult.setMessage(String.valueOf(preDeletedNum.get()));
    return executionResult;
  }

  @Override
  public TSStatus rollbackTableDeviceBlackList(final TTableDeviceDeletionWithPatternOrModReq req) {
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new SchemaRegionId(consensusGroupId.getId()),
                    new RollbackTableDevicesBlackListNode(
                        new PlanNodeId(""), req.getTableName(), req.getPatternOrModInfo()))
                .getStatus());
  }

  @Override
  public TSStatus invalidateMatchedTableDeviceCache(final TTableDeviceInvalidateCacheReq req) {
    DataNodeSchemaLockManager.getInstance()
        .takeWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    try {
      TableDeviceSchemaCache.getInstance()
          .invalidate(
              req.getDatabase(),
              req.getTableName(),
              DeleteDevice.constructPaths(
                  req.getDatabase(), req.getTableName(), req.getPatternInfo()));
      return StatusUtils.OK;
    } finally {
      DataNodeSchemaLockManager.getInstance()
          .releaseWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    }
  }

  @Override
  public TSStatus deleteDataForTableDevice(final TTableDeviceDeletionWithPatternOrModReq req) {
    if (req.getPatternOrModInfo().length == 0) {
      // TODO: Not supported by DeletionEntry, fetch blacklist from schema region
      return StatusUtils.OK;
    }
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new DataRegionId(consensusGroupId.getId()),
                    new RelationalDeleteDataNode(
                        new PlanNodeId(""),
                        DeleteDevice.constructModEntries(req.getPatternOrModInfo()),
                        // the request is only sent to associated region
                        null))
                .getStatus());
  }

  @Override
  public TSStatus deleteTableDeviceInBlackList(final TTableDeviceDeletionWithPatternOrModReq req) {
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId ->
            new RegionWriteExecutor()
                .execute(
                    new SchemaRegionId(consensusGroupId.getId()),
                    new DeleteTableDevicesInBlackListNode(
                        new PlanNodeId(""), req.getTableName(), req.getPatternOrModInfo()))
                .getStatus());
  }

  @Override
  public TDeviceViewResp detectTreeDeviceViewFieldType(final TDeviceViewReq req) {
    final TDeviceViewResp resp = new TDeviceViewResp();
    resp.setDeviewViewFieldTypeMap(new ConcurrentHashMap<>());
    final TSStatus status =
        executeInternalSchemaTask(
            req.getRegionIds(),
            consensusGroupId -> {
              final ISchemaRegion schemaRegion =
                  schemaEngine.getSchemaRegion(new SchemaRegionId(consensusGroupId.getId()));
              // Get pattern nodes, length is (prefix - 1) + tagNumber + 1(measurement)
              final String[] nodes = new String[req.getTagNumber() + req.getPrefixPattern().size()];
              Arrays.fill(nodes, "*");
              for (int i = 0; i < req.getPrefixPattern().size() - 1; ++i) {
                nodes[i] = req.getPrefixPattern().get(i);
              }
              final ExtendedPartialPath pathPattern =
                  new ExtendedPartialPath(nodes, req.isRestrict());
              final ISchemaSource<ITimeSeriesSchemaInfo> schemaSource =
                  SchemaSourceFactory.getTimeSeriesSchemaCountSource(
                      pathPattern,
                      false,
                      // Does not support logical view currently
                      SchemaFilterFactory.createViewTypeFilter(ViewType.BASE),
                      ClusterTemplateManager.getInstance().checkAllRelatedTemplate(pathPattern),
                      SchemaConstant.ALL_MATCH_SCOPE,
                      true,
                      true);
              try (final ISchemaReader<ITimeSeriesSchemaInfo> schemaReader =
                  schemaSource.getSchemaReader(schemaRegion)) {
                final Map<String, Byte> updateMap = resp.getDeviewViewFieldTypeMap();
                while (schemaReader.hasNext()) {
                  final IMeasurementSchema schema = schemaReader.next().getSchema();
                  final String measurementName = schema.getMeasurementName();

                  // For trimming
                  if (req.isSetRequiredMeasurements()
                      && !req.getRequiredMeasurements().contains(measurementName)) {
                    continue;
                  }
                  if (!updateMap.containsKey(measurementName)) {
                    updateMap.put(measurementName, schema.getTypeInByte());
                  } else if (schema.getTypeInByte() != updateMap.get(measurementName)
                      && !req.isTolerateTypeMismatch()) {
                    return RpcUtils.getStatus(
                        TSStatusCode.DATA_TYPE_MISMATCH,
                        String.format(
                            DataNodeMiscMessages
                                .MESSAGE_MULTIPLE_TYPES_ENCOUNTERED_WHEN_AUTO_DETECTING_TYPE_OF_MEASUREMENT_ARG_PLEASE_CHECK_6EDF48DB,
                            measurementName));
                  }
                }
              } catch (final Exception e) {
                LOGGER.warn(e.getMessage(), e);
                return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
              }
              return RpcUtils.SUCCESS_STATUS;
            });

    return resp.setStatus(status);
  }

  @Override
  public TSStatus invalidateColumnCache(final TInvalidateColumnCacheReq req) {
    DataNodeSchemaLockManager.getInstance()
        .takeWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    try {
      final byte dropKind = req.getColumnKind();
      TableDeviceSchemaCache.getInstance()
          .invalidate(
              req.getDatabase(),
              req.getTableName(),
              req.getColumnName(),
              TsTableColumnCategory.decodeDropKindCategory(dropKind),
              TsTableColumnCategory.decodeDropKindIsVariant(dropKind));
      return StatusUtils.OK;
    } finally {
      DataNodeSchemaLockManager.getInstance()
          .releaseWriteLock(SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    }
  }

  @Override
  public TSStatus deleteColumnData(final TDeleteColumnDataReq req) {
    final byte dropKind = req.getColumnKind();
    final TsTableColumnCategory category = TsTableColumnCategory.decodeDropKindCategory(dropKind);
    final boolean isVariantColumn = TsTableColumnCategory.decodeDropKindIsVariant(dropKind);
    return executeInternalSchemaTask(
        req.getRegionIdList(),
        consensusGroupId -> {
          if (isVariantColumn) {
            // Variant columns are field columns: the type bindings live in schema regions while
            // the column data lives in data regions, so the ConfigNode cleans both kinds of
            // regions and the requested region id tells which one this is
            return consensusGroupId.getType() == TConsensusGroupType.SchemaRegion
                ? new RegionWriteExecutor()
                    .execute(
                        new SchemaRegionId(consensusGroupId.getId()),
                        new TableVariantColumnDropNode(
                            new PlanNodeId(""), req.getTableName(), req.getColumnName()))
                    .getStatus()
                : deleteDataRegionColumnData(req, consensusGroupId);
          }
          if (category == TsTableColumnCategory.ATTRIBUTE) {
            return new RegionWriteExecutor()
                .execute(
                    new SchemaRegionId(consensusGroupId.getId()),
                    new TableAttributeColumnDropNode(
                        new PlanNodeId(""), req.getTableName(), req.getColumnName()))
                .getStatus();
          }
          return deleteDataRegionColumnData(req, consensusGroupId);
        });
  }

  private TSStatus deleteDataRegionColumnData(
      final TDeleteColumnDataReq req, final TConsensusGroupId consensusGroupId) {
    return new RegionWriteExecutor()
        .execute(
            new DataRegionId(consensusGroupId.getId()),
            new RelationalDeleteDataNode(
                req.isSetProcedureId()
                        && req.isSetTrackModFileProgress()
                        && req.isTrackModFileProgress()
                    ? SchemaDeletionModProgress.dropTablePlanNodeId(req.getProcedureId())
                    : new PlanNodeId(""),
                new TableDeletionEntry(
                    new DeletionPredicate(
                        req.getTableName(),
                        new TagPredicate.NOP(),
                        Collections.singletonList(req.getColumnName())),
                    new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE)),
                // the request is only sent to associated region
                null))
        .getStatus();
  }

  public TTestConnectionResp submitTestConnectionTask(final TNodeLocations nodeLocations) {
    return new TTestConnectionResp(
        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
        Stream.of(
                testAllConfigNodeConnection(nodeLocations.getConfigNodeLocations()),
                testAllDataNodeInternalServiceConnection(nodeLocations.getDataNodeLocations()),
                testAllDataNodeMPPServiceConnection(nodeLocations.getDataNodeLocations()),
                testAllDataNodeExternalServiceConnection(nodeLocations.getDataNodeLocations()))
            .flatMap(Collection::stream)
            .collect(Collectors.toList()));
  }

  @Override
  public TTestConnectionResp submitInternalTestConnectionTask(TNodeLocations nodeLocations)
      throws TException {
    Future<TTestConnectionResp> future =
        TOPOLOGY_PROBING_EXECUTOR.submit(
            () ->
                new TTestConnectionResp(
                    new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                    testAllDataNodeConnectionInHeartbeatChannel(
                        nodeLocations.getDataNodeLocations())));
    try {
      return future.get(TEST_CONNECTION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      return new TTestConnectionResp(
          new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
              .setMessage(
                  String.format(
                      DataNodeMiscMessages.TOPOLOGY_PROBING_TIMED_OUT_AFTER_S_MS,
                      TEST_CONNECTION_TIMEOUT_MS)),
          Collections.emptyList());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new TException(e);
    } catch (Exception e) {
      throw new TException(e);
    } finally {
      future.cancel(true);
    }
  }

  private static <Location, RequestType> List<TTestConnectionResult> testConnections(
      final List<Location> nodeLocations,
      final Function<Location, Integer> getId,
      final Function<Location, TEndPoint> getEndPoint,
      final TServiceType serviceType,
      final RequestType requestType,
      final Consumer<AsyncRequestContext<Object, TSStatus, RequestType, Location>> sendRequest) {
    final TSender sender =
        new TSender()
            .setDataNodeLocation(
                IoTDBDescriptor.getInstance().getConfig().generateLocalDataNodeLocation());
    return testConnectionsImpl(
        nodeLocations, sender, getId, getEndPoint, serviceType, requestType, sendRequest);
  }

  private List<TTestConnectionResult> testAllConfigNodeConnection(
      List<TConfigNodeLocation> configNodeLocations) {
    return testConnections(
        configNodeLocations,
        TConfigNodeLocation::getConfigNodeId,
        TConfigNodeLocation::getInternalEndPoint,
        TServiceType.ConfigNodeInternalService,
        DnToCnRequestType.TEST_CONNECTION,
        (AsyncRequestContext<Object, TSStatus, DnToCnRequestType, TConfigNodeLocation> handler) ->
            DnToCnInternalServiceAsyncRequestManager.getInstance()
                .sendAsyncRequest(
                    handler, TEST_CONNECTION_RETRY_NUM, TEST_CONNECTION_TIMEOUT_MS, true));
  }

  private List<TTestConnectionResult> testAllDataNodeConnectionInHeartbeatChannel(
      List<TDataNodeLocation> dataNodeLocations) {
    return testConnections(
        dataNodeLocations,
        TDataNodeLocation::getDataNodeId,
        TDataNodeLocation::getInternalEndPoint,
        TServiceType.DataNodeInternalService,
        DnToDnRequestType.TEST_CONNECTION,
        (AsyncRequestContext<Object, TSStatus, DnToDnRequestType, TDataNodeLocation> handler) ->
            DataNodeIntraHeartbeatManager.getInstance()
                .sendAsyncRequest(handler, 1, TEST_CONNECTION_TIMEOUT_MS, true));
  }

  private List<TTestConnectionResult> testAllDataNodeInternalServiceConnection(
      List<TDataNodeLocation> dataNodeLocations) {
    return testConnections(
        dataNodeLocations,
        TDataNodeLocation::getDataNodeId,
        TDataNodeLocation::getInternalEndPoint,
        TServiceType.DataNodeInternalService,
        DnToDnRequestType.TEST_CONNECTION,
        (AsyncRequestContext<Object, TSStatus, DnToDnRequestType, TDataNodeLocation> handler) ->
            DnToDnInternalServiceAsyncRequestManager.getInstance()
                .sendAsyncRequest(
                    handler, TEST_CONNECTION_RETRY_NUM, TEST_CONNECTION_TIMEOUT_MS, true));
  }

  private List<TTestConnectionResult> testAllDataNodeMPPServiceConnection(
      List<TDataNodeLocation> dataNodeLocations) {
    return testConnections(
        dataNodeLocations,
        TDataNodeLocation::getDataNodeId,
        TDataNodeLocation::getMPPDataExchangeEndPoint,
        TServiceType.DataNodeMPPService,
        DnToDnRequestType.TEST_CONNECTION,
        (AsyncRequestContext<Object, TSStatus, DnToDnRequestType, TDataNodeLocation> handler) ->
            DataNodeMPPServiceAsyncRequestManager.getInstance()
                .sendAsyncRequest(
                    handler, TEST_CONNECTION_RETRY_NUM, TEST_CONNECTION_TIMEOUT_MS, true));
  }

  private List<TTestConnectionResult> testAllDataNodeExternalServiceConnection(
      List<TDataNodeLocation> dataNodeLocations) {
    return testConnections(
        dataNodeLocations,
        TDataNodeLocation::getDataNodeId,
        TDataNodeLocation::getClientRpcEndPoint,
        TServiceType.DataNodeExternalService,
        DnToDnRequestType.TEST_CONNECTION,
        (AsyncRequestContext<Object, TSStatus, DnToDnRequestType, TDataNodeLocation> handler) ->
            DataNodeExternalServiceAsyncRequestManager.getInstance()
                .sendAsyncRequest(
                    handler, TEST_CONNECTION_RETRY_NUM, TEST_CONNECTION_TIMEOUT_MS, true));
  }

  @Override
  public TSStatus testConnectionEmptyRPC() throws TException {
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus updateClusterTopology(TUpdateClusterTopologyReq req) throws TException {
    clusterTopology.updateTopology(req.getDataNodes(), req.getTopology());
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  private PathPatternTree filterPathPatternTree(PathPatternTree patternTree, String database) {
    PathPatternTree filteredPatternTree = new PathPatternTree();
    try {
      PartialPath databasePattern = new PartialPath(database).concatNode(MULTI_LEVEL_PATH_WILDCARD);
      for (PartialPath pathPattern : patternTree.getOverlappedPathPatterns(databasePattern)) {
        filteredPatternTree.appendPathPattern(pathPattern);
      }
      filteredPatternTree.constructTree();
    } catch (IllegalPathException e) {
      // Won't reach here
    }
    return filteredPatternTree;
  }

  @Override
  public TDataNodeHeartbeatResp getDataNodeHeartBeat(TDataNodeHeartbeatReq req) throws TException {
    TDataNodeHeartbeatResp resp = new TDataNodeHeartbeatResp();

    // Update the fence threshold if the ConfigNode has sent a new value,
    // then renew the metadata lease based on the latest threshold.
    if (req.isSetFenceThresholdMs()) {
      MetadataLeaseManager.getInstance().updateFenceThresholdMs(req.getFenceThresholdMs());
    }

    // Renew the metadata lease: receiving a ConfigNode heartbeat means this DataNode is still in
    // contact with the cluster and may keep trusting its ConfigNode-pushed metadata caches.
    MetadataLeaseManager.getInstance().triggerCheckWithHeartBeat();

    // Judging leader if necessary
    if (req.isNeedJudgeLeader()) {
      // Always get logical clock before judging leader
      // to ensure that the leader is up-to-date
      resp.setConsensusLogicalTimeMap(getLogicalClockMap());
      resp.setJudgedLeaders(getJudgedLeaders());
    }

    // Sampling load if necessary
    if (req.isNeedSamplingLoad()) {
      TLoadSample loadSample = new TLoadSample();

      // Sample cpu load
      double cpuLoad =
          MetricService.getInstance()
              .getAutoGauge(
                  SystemMetric.SYS_CPU_LOAD.toString(),
                  MetricLevel.CORE,
                  Tag.NAME.toString(),
                  SYSTEM)
              .getValue();
      if (cpuLoad != 0) {
        loadSample.setCpuUsageRate(cpuLoad);
      }

      // Sample memory load
      double usedMemory = getMemory("jvm.memory.used.bytes");
      double maxMemory = getMemory("jvm.memory.max.bytes");
      if (usedMemory != 0 && maxMemory != 0) {
        loadSample.setMemoryUsageRate(usedMemory * 100 / maxMemory);
      }

      // Sample disk load
      sampleDiskLoad(loadSample);

      resp.setLoadSample(loadSample);

      resp.setRegionDisk(FileMetrics.getInstance().getRegionSizeMap());
      Map<Integer, Long> regionRawDataSize = new HashMap<>();
      CompressionRatio.getInstance()
          .getDataRegionRatioMap()
          .forEach((key, value) -> regionRawDataSize.put(Integer.parseInt(key), value.getLeft()));
      resp.setDataRegionRawDataSize(regionRawDataSize);
    }
    resp.setHeartbeatTimestamp(req.getHeartbeatTimestamp());
    // Read status and reason under the same monitor used by their setters.
    synchronized (commonConfig) {
      resp.setStatus(commonConfig.getNodeStatus().getStatus());
      final String statusReason = commonConfig.getStatusReason();
      if (statusReason != null) {
        resp.setStatusReason(statusReason);
      }
    }
    MetadataLeaseFencedException schemaUsageCollectionException = null;
    if (req.getSchemaRegionIds() != null) {
      spaceQuotaManager.updateSpaceQuotaUsage(req.getSpaceQuotaUsage());
      try {
        resp.setRegionDeviceUsageMap(
            schemaEngine.countDeviceNumBySchemaRegion(req.getSchemaRegionIds()));
        resp.setRegionSeriesUsageMap(
            schemaEngine.countTimeSeriesNumBySchemaRegion(req.getSchemaRegionIds()));
      } catch (final MetadataLeaseFencedException e) {
        schemaUsageCollectionException = e;
      }
    }
    if (req.getDataRegionIds() != null) {
      spaceQuotaManager.setDataRegionIds(req.getDataRegionIds());
      resp.setRegionDisk(spaceQuotaManager.getRegionDisk());
    }
    // Update schema quota if necessary
    try {
      SchemaEngine.getInstance().updateAndFillSchemaCountMap(req, resp);
    } catch (final MetadataLeaseFencedException e) {
      if (schemaUsageCollectionException == null) {
        schemaUsageCollectionException = e;
      }
    }
    if (schemaUsageCollectionException != null) {
      resp.unsetRegionDeviceUsageMap();
      resp.unsetRegionSeriesUsageMap();
      LOGGER.warn(
          DataNodeSchemaMessages
              .LOG_METADATA_LEASE_IS_FENCED_SKIP_REPORTING_SCHEMA_USAGE_IN_THIS_HEARTBEAT_81D36975,
          schemaUsageCollectionException);
    }

    // Update pipe meta if necessary
    if (req.isNeedPipeMetaList()) {
      PipeDataNodeAgent.task().collectPipeMetaList(resp);
    }

    collectAdditionalHeartbeatMetrics(req, resp);

    if (req.isSetConfigNodeEndPoints()) {
      if (ConfigNodeInfo.getInstance()
          .updateConfigNodeList(new ArrayList<>(req.getConfigNodeEndPoints()))) {
        resp.setConfirmedConfigNodeEndPoints(req.getConfigNodeEndPoints());
      }
    }

    if (req.isSetCurrentRegionOperations()) {
      RegionMigrateService.getInstance()
          .notifyRegionMigration(
              new TNotifyRegionMigrationReq(
                  req.getLogicalClock(),
                  req.getHeartbeatTimestamp(),
                  req.getCurrentRegionOperations()));
    }

    return resp;
  }

  /** Collects optional metrics after pipe metadata and before processing heartbeat updates. */
  private void collectAdditionalHeartbeatMetrics(
      TDataNodeHeartbeatReq req, TDataNodeHeartbeatResp resp) {}

  @Override
  public TSStatus updateRegionCache(TRegionRouteReq req) {
    final boolean result = ClusterPartitionFetcher.getInstance().updateRegionCache(req);
    if (!result) {
      return RpcUtils.getStatus(TSStatusCode.PARTITION_CACHE_UPDATE_ERROR);
    }

    if (isSubscriptionFeatureEnabled()) {
      // Notify consensus subscription queues of any preferred-writer changes
      try {
        ConsensusSubscriptionSetupHandler.onRegionRouteChanged(
            req.getRegionRouteMap(), req.getTimestamp());
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodeMiscMessages
                .MISC_LOG_FAILED_TO_PROCESS_CONSENSUS_SUBSCRIPTION_ROUTE_UPDATE_80D73E2B,
            e);
      }
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  private Map<TConsensusGroupId, Boolean> getJudgedLeaders() {
    Map<TConsensusGroupId, Boolean> result = new HashMap<>();
    DataRegionConsensusImpl.getInstance()
        .getAllConsensusGroupIds()
        .forEach(
            groupId ->
                result.put(
                    groupId.convertToTConsensusGroupId(),
                    DataRegionConsensusImpl.getInstance().isLeader(groupId)));

    SchemaRegionConsensusImpl.getInstance()
        .getAllConsensusGroupIds()
        .forEach(
            groupId ->
                result.put(
                    groupId.convertToTConsensusGroupId(),
                    SchemaRegionConsensusImpl.getInstance().isLeader(groupId)));

    return result;
  }

  private Map<TConsensusGroupId, Long> getLogicalClockMap() {
    Map<TConsensusGroupId, Long> result = new HashMap<>();
    DataRegionConsensusImpl.getInstance()
        .getAllConsensusGroupIds()
        .forEach(
            groupId ->
                result.put(
                    groupId.convertToTConsensusGroupId(),
                    DataRegionConsensusImpl.getInstance().getLogicalClock(groupId)));

    SchemaRegionConsensusImpl.getInstance()
        .getAllConsensusGroupIds()
        .forEach(
            groupId ->
                result.put(
                    groupId.convertToTConsensusGroupId(),
                    SchemaRegionConsensusImpl.getInstance().getLogicalClock(groupId)));

    return result;
  }

  private long getLogicalClock(TConsensusGroupId groupId) {
    switch (groupId.getType()) {
      case DataRegion:
        return DataRegionConsensusImpl.getInstance()
            .getLogicalClock(ConsensusGroupId.Factory.createFromTConsensusGroupId(groupId));
      case SchemaRegion:
        return SchemaRegionConsensusImpl.getInstance()
            .getLogicalClock(ConsensusGroupId.Factory.createFromTConsensusGroupId(groupId));
      default:
        throw new IllegalArgumentException(
            DataNodeMiscMessages.UNKNOWN_CONSENSUS_GROUP_TYPE + groupId.getType());
    }
  }

  private double getMemory(String gaugeName) {
    double result = 0d;
    try {
      //
      List<String> heapIds = Arrays.asList("PS Eden Space", "PS Old Eden", "Ps Survivor Space");
      List<String> noHeapIds = Arrays.asList("Code Cache", "Compressed Class Space", "Metaspace");

      for (String id : heapIds) {
        AutoGauge gauge =
            MetricService.getInstance()
                .getAutoGauge(gaugeName, MetricLevel.IMPORTANT, "id", id, "area", "heap");
        result += gauge.getValue();
      }
      for (String id : noHeapIds) {
        AutoGauge gauge =
            MetricService.getInstance()
                .getAutoGauge(gaugeName, MetricLevel.IMPORTANT, "id", id, "area", "noheap");
        result += gauge.getValue();
      }
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.FAILED_GET_MEMORY_FROM_METRIC, e);
      return 0d;
    }
    return result;
  }

  void sampleDiskLoad(TLoadSample loadSample) {
    double availableDisk = systemMetrics.getSystemDiskAvailableSpace();
    double totalDisk = systemMetrics.getSystemDiskTotalSpace();

    if (availableDisk != 0 && totalDisk != 0) {
      double freeDiskRatio = availableDisk / totalDisk;
      loadSample.setFreeDiskSpace(availableDisk);
      loadSample.setDiskUsageRate(1d - freeDiskRatio);
      // Reset NodeStatus if necessary
      if (freeDiskRatio < commonConfig.getDiskSpaceWarningThreshold()) {
        LOGGER.warn(
            DataNodeMiscMessages
                .MISC_LOG_THE_AVAILABLE_DISK_SPACE_IS_THE_TOTAL_DISK_SPACE_IS_AND_4506856F,
            RamUsageEstimator.humanReadableUnits((long) availableDisk),
            RamUsageEstimator.humanReadableUnits((long) totalDisk),
            freeDiskRatio,
            commonConfig.getDiskSpaceWarningThreshold());
        commonConfig.setNodeStatusWithReason(NodeStatus.ReadOnly, NodeStatus.DISK_FULL);
      } else {
        commonConfig.tryRecoverFromDiskFull();
      }
    }
  }

  @Override
  public TSStatus invalidatePermissionCache(TInvalidatePermissionCacheReq req) {
    if (req.isSetNeedDisconnect() && req.isNeedDisconnect()) {
      return unlockAccountAndInvalidateCache(req);
    }
    if (AuthorityChecker.invalidateCache(req.getUsername(), req.getRoleName())) {
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    }
    return RpcUtils.getStatus(TSStatusCode.CLEAR_PERMISSION_CACHE_ERROR);
  }

  private TSStatus unlockAccountAndInvalidateCache(TInvalidatePermissionCacheReq req) {
    // For account-unlock broadcasts, roleName carries the optional login address.
    AuthorityChecker.getUserId(req.getUsername())
        .ifPresent(userId -> LoginLockManager.getInstance().unlock(userId, req.getRoleName()));
    if (AuthorityChecker.invalidateCache(req.getUsername(), null)) {
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    }
    return RpcUtils.getStatus(TSStatusCode.CLEAR_PERMISSION_CACHE_ERROR);
  }

  @Override
  public TSStatus enableSeparationOfAdminPower() throws TException {
    return null;
  }

  @Override
  public TSStatus merge() throws TException {
    try {
      storageEngine.mergeAll();
    } catch (StorageEngineException e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus startRepairData() throws TException {
    if (!storageEngine.isReadyForNonReadWriteFunctions()) {
      return RpcUtils.getStatus(
          TSStatusCode.EXECUTE_STATEMENT_ERROR,
          DataNodeQueryMessages.QUERY_EXCEPTION_NOT_ALL_SG_IS_READY_9F51CF3E);
    }
    if (!CompactionTaskManager.getInstance().isInit()) {
      return RpcUtils.getStatus(
          TSStatusCode.EXECUTE_STATEMENT_ERROR,
          DataNodeQueryMessages
              .QUERY_EXCEPTION_CANNOT_START_REPAIR_TASK_BECAUSE_COMPACTION_IS_NOT_ENABLED_975C8DCD);
    }
    try {
      if (storageEngine.repairData()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      } else {
        if (CompactionScheduleTaskManager.getRepairTaskManagerInstance().getRepairTaskStatus()
            == RepairTaskStatus.STOPPING) {
          return RpcUtils.getStatus(
              TSStatusCode.EXECUTE_STATEMENT_ERROR,
              DataNodeMiscMessages.EXCEPTION_PREVIOUS_REPAIR_TASK_IS_STILL_STOPPING_F6FAD84A);
        } else {
          return RpcUtils.getStatus(
              TSStatusCode.EXECUTE_STATEMENT_ERROR,
              DataNodeMiscMessages.EXCEPTION_ALREADY_HAVE_A_RUNNING_REPAIR_TASK_826E4880);
        }
      }
    } catch (StorageEngineException e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
  }

  @Override
  public TSStatus stopRepairData() throws TException {
    try {
      storageEngine.stopRepairData();
    } catch (StorageEngineException e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus flush(TFlushReq req) throws TException {
    try {
      storageEngine.operateFlush(req, false);
    } catch (Exception e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus clearCache(final Set<Integer> clearCacheOptions) throws TException {
    return clearCacheImpl(
        clearCacheOptions.stream()
            .map(i -> CacheClearOptions.values()[i])
            .collect(Collectors.toSet()));
  }

  public TSStatus clearCacheImpl(final Set<CacheClearOptions> options) {
    try {
      if (options.contains(CacheClearOptions.DEFAULT)
          || options.contains(CacheClearOptions.QUERY)) {
        storageEngine.clearCache();
      }
      if (options.contains(CacheClearOptions.AUTH)) {
        AuthorityChecker.invalidateAllCache();
      }
      if (options.contains(CacheClearOptions.QUERY)
          && options.contains(CacheClearOptions.TABLE_ATTRIBUTE)
          && options.contains(CacheClearOptions.TREE_SCHEMA)) {
        tableDeviceSchemaCache.invalidateAll();
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }
      if (options.contains(CacheClearOptions.QUERY)) {
        tableDeviceSchemaCache.invalidateLastCache();
      }
      if (options.contains(CacheClearOptions.TABLE_ATTRIBUTE)) {
        tableDeviceSchemaCache.invalidateAttributeCache();
      }
      if (options.contains(CacheClearOptions.TREE_SCHEMA)) {
        tableDeviceSchemaCache.invalidateTreeSchema();
      }
    } catch (final Exception e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus setConfiguration(TSetConfigurationReq req) {
    return StorageEngine.getInstance().setConfiguration(req);
  }

  @Override
  public TSStatus settle(TSettleReq req) throws TException {
    return SettleRequestHandler.getInstance().handleSettleRequest(req);
  }

  @Override
  public TSStatus loadConfiguration() throws TException {
    try {
      IoTDBDescriptor.getInstance().loadHotModifiedProps();
    } catch (Exception e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TShowConfigurationResp showConfiguration() {
    TShowConfigurationResp resp =
        new TShowConfigurationResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS), "");
    try {
      URL propsUrl = IoTDBDescriptor.getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
      resp.setContent(ConfigurationFileUtils.readConfigFileContent(propsUrl));
    } catch (Exception e) {
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage()));
    }
    return resp;
  }

  @Override
  public TShowAppliedConfigurationsResp showAppliedConfigurations() throws TException {
    TShowAppliedConfigurationsResp resp =
        new TShowAppliedConfigurationsResp(RpcUtils.SUCCESS_STATUS);
    try {
      resp.setData(ConfigurationFileUtils.getAppliedProperties());
    } catch (Exception e) {
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage()));
    }
    return resp;
  }

  @Override
  public TSStatus setSystemStatus(String status) throws TException {
    try {
      NodeStatus nodeStatus = NodeStatus.parse(status);
      if (nodeStatus == NodeStatus.ReadOnly) {
        commonConfig.setNodeStatusWithReason(NodeStatus.ReadOnly, NodeStatus.MANUAL);
      } else {
        commonConfig.setNodeStatus(nodeStatus);
      }
      if (nodeStatus == NodeStatus.Removing) {
        SubscriptionReceiverV1.handleNodeRetirement();
      }
    } catch (Exception e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus killQueryInstance(TKillQueryInstanceReq req) {
    Coordinator coordinator = Coordinator.getInstance();
    String queryId = req.getQueryId();
    String allowedUsername = req.getAllowedUsername();
    if (queryId == null) {
      // Look up discovery first so a concurrent handoff cannot hide the query from both maps.
      List<MPPQueryContext> discoveries = coordinator.getPivotDiscoveryContexts();
      List<IQueryExecution> executions = coordinator.getAllQueryExecutions();
      // Snapshot both registries before notifying listeners. A later publication is cancelled
      // by setQueryExecution and cannot also be in this broadcast's execution snapshot.
      QueryExecution.CancellationBatch cancelOnce = new QueryExecution.CancellationBatch();
      discoveries.stream()
          .filter(MPPQueryContext::isQuery)
          .filter(
              context -> allowedUsername == null || allowedUsername.equals(context.getUsername()))
          .forEach(context -> context.cancelQueryWith(cancelOnce));
      executions.stream()
          .filter(
              iQueryExecution ->
                  allowedUsername == null || allowedUsername.equals(iQueryExecution.getUser()))
          .forEach(cancelOnce);
    } else {
      MPPQueryContext discovery = coordinator.getPivotDiscoveryContext(queryId);
      if (discovery != null && discovery.isQuery()) {
        if (allowedUsername != null && !allowedUsername.equals(discovery.getUsername())) {
          return new TSStatus(TSStatusCode.NO_PERMISSION.getStatusCode());
        }
        discovery.cancelQuery();
        return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      }
      Optional<IQueryExecution> queryExecution =
          coordinator.getAllQueryExecutions().stream()
              .filter(execution -> execution.getQueryId().equals(queryId))
              .findAny();
      if (queryExecution.isPresent()) {
        if (allowedUsername != null && !allowedUsername.equals(queryExecution.get().getUser())) {
          return new TSStatus(TSStatusCode.NO_PERMISSION.getStatusCode());
        }
        queryExecution.get().cancel();
      } else {
        return new TSStatus(TSStatusCode.NO_SUCH_QUERY.getStatusCode())
            .setMessage(DataNodeMiscMessages.NO_SUCH_QUERY);
      }
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus setTTL(TSetTTLReq req) throws TException {
    try {
      return storageEngine.setTTL(req);
    } catch (IllegalPathException e) {
      return RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, e.getMessage());
    }
  }

  @Override
  public TSStatus updateTemplate(final TUpdateTemplateReq req) {
    switch (TemplateInternalRPCUpdateType.getType(req.type)) {
      case ROLLBACK_INVALIDATE_TEMPLATE_SET_INFO:
        ClusterTemplateManager.getInstance().addTemplateSetInfo(req.getTemplateInfo());
        break;
      case INVALIDATE_TEMPLATE_SET_INFO:
        ClusterTemplateManager.getInstance().invalidateTemplateSetInfo(req.getTemplateInfo());
        break;
      case ADD_TEMPLATE_PRE_SET_INFO:
        DataNodeSchemaLockManager.getInstance()
            .takeWriteLock(SchemaLockType.TIMESERIES_VS_TEMPLATE);
        try {
          ClusterTemplateManager.getInstance().addTemplatePreSetInfo(req.getTemplateInfo());
        } finally {
          DataNodeSchemaLockManager.getInstance()
              .releaseWriteLock(SchemaLockType.TIMESERIES_VS_TEMPLATE);
        }
        break;
      case COMMIT_TEMPLATE_SET_INFO:
        ClusterTemplateManager.getInstance().commitTemplatePreSetInfo(req.getTemplateInfo());
        break;
      case UPDATE_TEMPLATE_INFO:
        Template newTemplate =
            TemplateInternalRPCUtil.parseUpdateTemplateInfoBytes(
                ByteBuffer.wrap(req.getTemplateInfo()));
        Template oldTemplate =
            ClusterTemplateManager.getInstance().getTemplate(newTemplate.getId());
        ClusterTemplateManager.getInstance().updateTemplateInfo(newTemplate);
        long delta =
            newTemplate.getMeasurementNumber()
                - (oldTemplate == null ? 0 : oldTemplate.getMeasurementNumber());
        if (delta != 0) {
          SchemaEngine.getInstance()
              .updateSubtreeMeasurementCountForTemplate(newTemplate.getId(), delta);
        }
        if (TreeToTableViewCache.getInstance().hasView()) {
          // ViewColumnAutoSync.sync, which collects the views from the index and asks CN to add the
          // columns.
          try {
            final Map<PartialPath, List<Pair<String, TSDataType>>> device2Measurements =
                collectDevicesUsingExtendedTemplate(oldTemplate, newTemplate);
            ViewColumnAutoSyncTrigger.sync(
                device2Measurements, EXTEND_DEVICE_TEMPLATE_ID_PREFIX + newTemplate.getId());
          } catch (final Exception e) {
            ViewColumnAutoSyncTrigger.LOGGER.warn(
                DataNodeMiscMessages
                    .LOG_FAILED_TO_COLLECT_THE_DEVICES_USING_THE_EXTENDED_TEMPLATE_ARG_AB32D554,
                newTemplate.getName(),
                e);
          }
        }

        break;
      default:
        LOGGER.warn(DataNodeMiscMessages.UNSUPPORTED_TYPE_UPDATING_TEMPLATE, req.type);
        return RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER);
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  /**
   * The devices which activated the template, each with the measurements the extension added to it:
   * the tree-to-table views covering these devices need them as columns.
   *
   * <p>The measurements come from comparing the new template with the old one. The devices come
   * from the schema regions, where every device which uses a template records its id, see {@code
   * EntityTraverser}; the template manager only knows where a template is mounted, so it cannot
   * tell which devices use it.
   */
  private Map<PartialPath, List<Pair<String, TSDataType>>> collectDevicesUsingExtendedTemplate(
      final Template oldTemplate, final Template newTemplate) throws Exception {
    final List<Pair<String, TSDataType>> extendedMeasurements =
        newTemplate.getSchemaMap().values().stream()
            .filter(
                schema ->
                    Objects.isNull(oldTemplate)
                        || !oldTemplate.getSchemaMap().containsKey(schema.getMeasurementName()))
            .map(schema -> new Pair<>(schema.getMeasurementName(), schema.getType()))
            .toList();
    final Pair<Template, List<PartialPath>> templateSetInfo =
        ClusterTemplateManager.getInstance().getAllPathsSetTemplate(newTemplate.getName());
    final List<PartialPath> setPaths =
        Objects.isNull(templateSetInfo) ? null : templateSetInfo.getRight();
    if (extendedMeasurements.isEmpty() || Objects.isNull(setPaths)) {
      return Collections.emptyMap();
    }

    final Map<PartialPath, List<Pair<String, TSDataType>>> device2Measurements = new HashMap<>();
    Collection<ISchemaRegion> allSchemaRegions = SchemaEngine.getInstance().getAllSchemaRegions();
    for (final PartialPath setPath : setPaths) {
      // A device which is exactly the mount path has the template too, but "setPath.**" only
      // matches its descendants, so the mount path itself is read with a pattern of its own.
      final List<PartialPath> devicePatterns =
          Arrays.asList(setPath, setPath.concatNode(MULTI_LEVEL_PATH_WILDCARD));
      for (final ISchemaRegion schemaRegion : allSchemaRegions) {
        if (!setPath.startsWithOrPrefixOf(
            PathUtils.splitPathToDetachedNodes(schemaRegion.getDatabaseFullPath()))) {
          continue;
        }
        for (final PartialPath devicePattern : devicePatterns) {
          try (final ISchemaReader<IDeviceSchemaInfo> deviceReader =
              schemaRegion.getDeviceReader(
                  SchemaRegionReadPlanFactory.getShowDevicesPlan(
                      devicePattern,
                      0,
                      0,
                      false,
                      newTemplate.getId(),
                      SchemaConstant.ALL_MATCH_SCOPE))) {
            while (deviceReader.hasNext()) {
              device2Measurements
                  .computeIfAbsent(
                      deviceReader.next().getPartialPath(), device -> new ArrayList<>())
                  .addAll(extendedMeasurements);
            }
          }
        }
      }
    }
    return device2Measurements;
  }

  @Override
  public TSStatus deleteRegion(TConsensusGroupId tconsensusGroupId) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    ConsensusGroupId consensusGroupId =
        ConsensusGroupId.Factory.createFromTConsensusGroupId(tconsensusGroupId);
    boolean consensusGroupDeleted = true;
    if (consensusGroupId instanceof DataRegionId) {
      try {
        DataRegionConsensusImpl.getInstance().deleteLocalPeer(consensusGroupId);
      } catch (ConsensusException e) {
        if (!(e instanceof ConsensusGroupNotExistException)) {
          return RpcUtils.getStatus(TSStatusCode.DELETE_REGION_ERROR, e.getMessage());
        }
        consensusGroupDeleted = false;
      }
      return getDeleteRegionStatus(
          regionManager.deleteDataRegion((DataRegionId) consensusGroupId), consensusGroupDeleted);
    } else {
      try {
        SchemaRegionConsensusImpl.getInstance().deleteLocalPeer(consensusGroupId);
      } catch (ConsensusException e) {
        if (!(e instanceof ConsensusGroupNotExistException)) {
          return RpcUtils.getStatus(TSStatusCode.DELETE_REGION_ERROR, e.getMessage());
        }
        consensusGroupDeleted = false;
      }
      return getDeleteRegionStatus(
          regionManager.deleteSchemaRegion((SchemaRegionId) consensusGroupId),
          consensusGroupDeleted);
    }
  }

  private TSStatus getDeleteRegionStatus(
      TSStatus localRegionStatus, boolean consensusGroupDeleted) {
    if (consensusGroupDeleted
        && localRegionStatus.getCode() == TSStatusCode.REGION_NOT_EXIST.getStatusCode()) {
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    }
    return localRegionStatus;
  }

  @Override
  public TRegionLeaderChangeResp changeRegionLeader(TRegionLeaderChangeReq req) {
    LOGGER.info(DataNodeMiscMessages.CHANGE_REGION_LEADER, req);
    TRegionLeaderChangeResp resp = new TRegionLeaderChangeResp();

    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      resp.setStatus(consensusStatus);
      return resp;
    }

    TSStatus successStatus = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    TConsensusGroupId tgId = req.getRegionId();
    ConsensusGroupId regionId = ConsensusGroupId.Factory.createFromTConsensusGroupId(tgId);
    TEndPoint newNode = getConsensusEndPoint(req.getNewLeaderNode(), regionId);
    Peer newLeaderPeer = new Peer(regionId, req.getNewLeaderNode().getDataNodeId(), newNode);

    if (isLeader(regionId)) {
      String msg =
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_CHANGEREGIONLEADER_THE_CURRENT_DATANODE_ARG_IS_ALREADY_THE_LEADER_OF_REGIONGROUP_ARG_SKIP_LEADER_TRANSFER_68699742,
              Objects.toString(req.getNewLeaderNode().getDataNodeId()),
              Objects.toString(regionId));
      LOGGER.info(msg);
      resp.setStatus(successStatus.setMessage(msg));
      resp.setConsensusLogicalTimestamp(getLogicalClock(req.getRegionId()));
      return resp;
    }

    LOGGER.info(
        DataNodeMiscMessages
            .MISC_LOG_CHANGEREGIONLEADER_START_CHANGE_THE_LEADER_OF_REGIONGROUP_248A99AD,
        regionId,
        req.getNewLeaderNode().getDataNodeId());
    resp.setStatus(transferLeader(regionId, newLeaderPeer));
    resp.setConsensusLogicalTimestamp(getLogicalClock(req.getRegionId()));
    return resp;
  }

  private TSStatus transferLeader(ConsensusGroupId regionId, Peer newLeaderPeer) {
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    try {
      if (regionId instanceof DataRegionId) {
        DataRegionConsensusImpl.getInstance().transferLeader(regionId, newLeaderPeer);
      } else if (regionId instanceof SchemaRegionId) {
        SchemaRegionConsensusImpl.getInstance().transferLeader(regionId, newLeaderPeer);
      } else {
        status.setCode(TSStatusCode.REGION_LEADER_CHANGE_ERROR.getStatusCode());
        status.setMessage(DataNodeMiscMessages.CHANGE_REGION_LEADER_ERROR_REGION_TYPE + regionId);
        return status;
      }
    } catch (ConsensusException e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_CHANGEREGIONLEADER_FAILED_TO_CHANGE_THE_LEADER_OF_REGIONGROUP_F1A1DC14,
          regionId,
          e);
      status.setCode(TSStatusCode.REGION_LEADER_CHANGE_ERROR.getStatusCode());
      status.setMessage(e.getMessage());
      return status;
    }

    status.setMessage(
        DataNodeMiscMessages
                .MESSAGE_CHANGEREGIONLEADER_SUCCESSFULLY_CHANGE_LEADER_REGIONGROUP_462797B4
            + regionId
            + DataNodeMiscMessages.MESSAGE_MESSAGE_3501C7E6
            + newLeaderPeer.getNodeId());
    return status;
  }

  private boolean isLeader(ConsensusGroupId regionId) {
    if (regionId instanceof DataRegionId) {
      return DataRegionConsensusImpl.getInstance().isLeader(regionId);
    }
    if (regionId instanceof SchemaRegionId) {
      return SchemaRegionConsensusImpl.getInstance().isLeader(regionId);
    }
    LOGGER.warn(DataNodeMiscMessages.REGION_TYPE_ILLEGAL, regionId);
    return false;
  }

  @Override
  public TSStatus createNewRegionPeer(TCreatePeerReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    ConsensusGroupId regionId =
        ConsensusGroupId.Factory.createFromTConsensusGroupId(req.getRegionId());
    List<Peer> peers =
        req.getRegionLocations().stream()
            .map(
                location ->
                    new Peer(
                        regionId,
                        location.getDataNodeId(),
                        getConsensusEndPoint(location, regionId)))
            .collect(Collectors.toList());
    TSStatus status = createNewRegion(regionId, req.getStorageGroup());
    if (!isSucceed(status)) {
      return status;
    }
    return createNewRegionPeer(regionId, peers);
  }

  @Override
  public TSStatus addRegionPeer(TMaintainPeerReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    TConsensusGroupId regionId = req.getRegionId();
    String selectedDataNodeIP = req.getDestNode().getInternalEndPoint().getIp();
    boolean submitSucceed = RegionMigrateService.getInstance().submitAddRegionPeerTask(req);
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    if (submitSucceed) {
      LOGGER.info(
          DataNodeMiscMessages
              .MISC_LOG_SUCCESSFULLY_SUBMIT_ADDREGIONPEER_TASK_FOR_REGION_TARGET_64183781,
          regionId,
          selectedDataNodeIP);
      return status;
    }
    status.setCode(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
    status.setMessage(DataNodeMiscMessages.SUBMIT_ADD_REGION_PEER_TASK_FAILED_REGION + regionId);
    return status;
  }

  @Override
  public TSStatus removeRegionPeer(TMaintainPeerReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    TConsensusGroupId regionId = req.getRegionId();
    String selectedDataNodeIP = req.getDestNode().getInternalEndPoint().getIp();
    boolean submitSucceed = RegionMigrateService.getInstance().submitRemoveRegionPeerTask(req);
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    if (submitSucceed) {
      LOGGER.info(
          DataNodeMiscMessages
              .MISC_LOG_SUCCESSFULLY_SUBMIT_REMOVEREGIONPEER_TASK_FOR_REGION_DATANODE_9B74B948,
          regionId,
          selectedDataNodeIP);
      return status;
    }
    status.setCode(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
    status.setMessage(DataNodeMiscMessages.SUBMIT_REMOVE_REGION_PEER_TASK_FAILED_REGION + regionId);
    return status;
  }

  @Override
  public TSStatus deleteOldRegionPeer(TMaintainPeerReq req) {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    TConsensusGroupId regionId = req.getRegionId();
    String selectedDataNodeIP = req.getDestNode().getInternalEndPoint().getIp();
    boolean submitSucceed = RegionMigrateService.getInstance().submitDeleteOldRegionPeerTask(req);
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    if (submitSucceed) {
      LOGGER.info(
          DataNodeMiscMessages
              .MISC_LOG_SUCCESSFULLY_SUBMIT_DELETEOLDREGIONPEER_TASK_FOR_REGION_3F3BB495,
          regionId,
          selectedDataNodeIP);
      return status;
    }
    status.setCode(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
    status.setMessage(
        DataNodeMiscMessages.SUBMIT_DELETE_OLD_REGION_PEER_TASK_FAILED_REGION + regionId);
    return status;
  }

  // TODO: return which DataNode fail
  @Override
  public TSStatus resetPeerList(TResetPeerListReq req) throws TException {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    return RegionMigrateService.getInstance().resetPeerList(req);
  }

  @Override
  public TRegionMigrateResult getRegionMaintainResult(long taskId) throws TException {
    return RegionMigrateService.getInstance().getRegionMaintainResult(taskId);
  }

  @Override
  public TSStatus notifyRegionMigration(TNotifyRegionMigrationReq req) throws TException {
    TSStatus consensusStatus = waitForConsensusStarted();
    if (consensusStatus != null) {
      return consensusStatus;
    }
    RegionMigrateService.getInstance().notifyRegionMigration(req);
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  private TSStatus createNewRegion(ConsensusGroupId regionId, String database) {
    return regionManager.createNewRegion(regionId, database);
  }

  @Override
  public TSStatus createFunction(TCreateFunctionInstanceReq req) {
    try {
      UDFInformation udfInformation = UDFInformation.deserialize(req.udfInformation);
      UDFManagementService.getInstance().register(udfInformation, req.jarFile);
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CREATE_UDF_ON_DATANODE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  @Override
  public TSStatus dropFunction(TDropFunctionInstanceReq req) {
    try {
      UDFManagementService.getInstance()
          .deregister(req.model, req.getFunctionName(), req.isNeedToDeleteJar());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.DROP_UDF_ON_DATANODE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  @Override
  public TSStatus createTriggerInstance(TCreateTriggerInstanceReq req) {
    TriggerInformation triggerInformation = TriggerInformation.deserialize(req.triggerInformation);
    try {
      // Register trigger information with TriggerRegistrationService
      // Config nodes take responsibility for synchronization control
      TriggerManagementService.getInstance().register(triggerInformation, req.jarFile);
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_CREATING_TRIGGER_INSTANCE_FOR_TRIGGER_5A8F8890,
          triggerInformation.getTriggerName(),
          e);
      return new TSStatus(TSStatusCode.CREATE_TRIGGER_INSTANCE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus activeTriggerInstance(TActiveTriggerInstanceReq req) {
    try {
      TriggerManagementService.getInstance().activeTrigger(req.triggerName);
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_DURING_ACTIVE_TRIGGER_INSTANCE_FOR_TRIGGER_7731ECF2,
          req.triggerName,
          e);
      return new TSStatus(TSStatusCode.ACTIVE_TRIGGER_INSTANCE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus inactiveTriggerInstance(TInactiveTriggerInstanceReq req) {
    try {
      TriggerManagementService.getInstance().inactiveTrigger(req.triggerName);
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_TRY_TO_INACTIVE_TRIGGER_INSTANCE_FOR_FA93D7E7,
          req.triggerName,
          e);
      return new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }

    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus dropTriggerInstance(TDropTriggerInstanceReq req) {
    try {
      TriggerManagementService.getInstance().dropTrigger(req.triggerName, req.needToDeleteJarFile);
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_DROPPING_TRIGGER_INSTANCE_FOR_TRIGGER_23B94EBE,
          req.triggerName,
          e);
      return new TSStatus(TSStatusCode.DROP_TRIGGER_INSTANCE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus updateTriggerLocation(TUpdateTriggerLocationReq req) {
    try {
      TriggerManagementService.getInstance()
          .updateLocationOfStatefulTrigger(req.triggerName, req.newLocation);
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_ERROR_OCCURRED_WHEN_UPDATING_LOCATION_FOR_TRIGGER_THE_CAUSE_1C076D98,
          req.triggerName,
          e);
      return new TSStatus(TSStatusCode.UPDATE_TRIGGER_LOCATION_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TFireTriggerResp fireTrigger(TFireTriggerReq req) {
    String triggerName = req.getTriggerName();
    TriggerExecutor executor = TriggerManagementService.getInstance().getExecutor(triggerName);
    // No executor for given trigger name on this data node
    if (executor == null) {
      return new TFireTriggerResp(false, TriggerFireResult.FAILED_NO_TERMINATION.getId());
    }
    TriggerFireResult result = TriggerFireResult.SUCCESS;
    try {
      boolean fireResult =
          executor.fire(
              Tablet.deserialize(req.tablet), TriggerEvent.construct(req.getTriggerEvent()));
      if (!fireResult) {
        result =
            executor.getFailureStrategy().equals(FailureStrategy.PESSIMISTIC)
                ? TriggerFireResult.TERMINATION
                : TriggerFireResult.FAILED_NO_TERMINATION;
      }
    } catch (Exception e) {
      result =
          executor.getFailureStrategy().equals(FailureStrategy.PESSIMISTIC)
              ? TriggerFireResult.TERMINATION
              : TriggerFireResult.FAILED_NO_TERMINATION;
    }
    return new TFireTriggerResp(true, result.getId());
  }

  private TEndPoint getConsensusEndPoint(
      TDataNodeLocation nodeLocation, ConsensusGroupId regionId) {
    if (regionId instanceof DataRegionId) {
      return nodeLocation.getDataRegionConsensusEndPoint();
    }
    return nodeLocation.getSchemaRegionConsensusEndPoint();
  }

  private boolean isSubscriptionFeatureEnabled() {
    return SubscriptionConfig.getInstance().getSubscriptionEnabled()
        && PipeDataNodeAgent.isSubscriptionFeatureEnabled();
  }

  @Override
  public TSStatus createPipePlugin(TCreatePipePluginInstanceReq req) {
    try {
      PipePluginMeta pipePluginMeta = PipePluginMeta.deserialize(req.pipePluginMeta);
      PipeDataNodeAgent.plugin().register(pipePluginMeta, req.jarFile);
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CREATE_PIPE_PLUGIN_ON_DATANODE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  @Override
  public TSStatus dropPipePlugin(TDropPipePluginInstanceReq req) {
    try {
      PipeDataNodeAgent.plugin().deregister(req.getPipePluginName(), req.isNeedToDeleteJar());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.DROP_PIPE_PLUGIN_ON_DATANODE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  @Override
  public TExternalServiceListResp getBuiltInService() {
    try {

      List<TExternalServiceEntry> serviceEntries =
          ExternalServiceManagementService.getInstance().getBuiltInServices();
      return new TExternalServiceListResp(
          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), serviceEntries);
    } catch (Exception e) {
      return new TExternalServiceListResp(
          new TSStatus(TSStatusCode.GET_BUILTIN_EXTERNAL_SERVICE_ERROR.getStatusCode())
              .setMessage(e.getMessage()),
          Collections.emptyList());
    }
  }

  private boolean isSucceed(TSStatus status) {
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode();
  }

  private TSStatus createNewRegionPeer(ConsensusGroupId regionId, List<Peer> peers) {
    LOGGER.info(
        DataNodeMiscMessages.MISC_LOG_START_TO_CREATENEWREGIONPEER_TO_REGION_6DCE04AD,
        REGION_MIGRATE_PROCESS,
        peers,
        regionId);
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    try {
      if (regionId instanceof DataRegionId) {
        // RatisConsensus requires an empty peer list during region transition
        final List<Peer> createPeers =
            ConsensusFactory.RATIS_CONSENSUS.equals(
                    IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass())
                ? Collections.emptyList()
                : peers;
        DataRegionConsensusImpl.getInstance().createLocalPeer(regionId, createPeers);
      } else {
        // RatisConsensus requires an empty peer list during region transition
        final List<Peer> createPeers =
            ConsensusFactory.RATIS_CONSENSUS.equals(
                    IoTDBDescriptor.getInstance()
                        .getConfig()
                        .getSchemaRegionConsensusProtocolClass())
                ? Collections.emptyList()
                : peers;
        SchemaRegionConsensusImpl.getInstance().createLocalPeer(regionId, createPeers);
      }
    } catch (ConsensusException e) {
      if (!(e instanceof ConsensusGroupAlreadyExistException)) {
        LOGGER.warn(
            DataNodeMiscMessages
                .MISC_LOG_CREATENEWREGIONPEER_ERROR_PEERS_REGIONID_ERRORMESSAGE_2EDAE3C8,
            REGION_MIGRATE_PROCESS,
            peers,
            regionId,
            e);
        status.setCode(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
        status.setMessage(e.getMessage());
        return status;
      }
    }
    LOGGER.info(
        DataNodeMiscMessages.MISC_LOG_SUCCEED_TO_CREATENEWREGIONPEER_FOR_REGION_FDF176E3,
        REGION_MIGRATE_PROCESS,
        peers,
        regionId);
    if (isRatisConsensusRegion(regionId)) {
      KillPoint.setKillPoint(DataNodeKillPoints.DESTINATION_CREATE_LOCAL_PEER);
    }
    status.setMessage(DataNodeMiscMessages.CREATE_NEW_REGION_PEER_SUCCEED_REGION_ID + regionId);
    return status;
  }

  private boolean isRatisConsensusRegion(ConsensusGroupId regionId) {
    return regionId instanceof DataRegionId
        ? ConsensusFactory.RATIS_CONSENSUS.equals(
            IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass())
        : ConsensusFactory.RATIS_CONSENSUS.equals(
            IoTDBDescriptor.getInstance().getConfig().getSchemaRegionConsensusProtocolClass());
  }

  @Override
  public TSStatus cleanDataNodeCache(TCleanDataNodeCacheReq req) {
    LOGGER.info(DataNodeMiscMessages.START_DISABLE_DATA_NODE, req);
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    status.setMessage(DataNodeMiscMessages.DISABLE_DATANODE_SUCCEED);
    // TODO what need to clean?
    ClusterPartitionFetcher.getInstance().invalidAllCache();
    TreeDeviceSchemaCacheManager.getInstance().takeWriteLock();
    try {
      TreeDeviceSchemaCacheManager.getInstance().cleanUp();
    } finally {
      TreeDeviceSchemaCacheManager.getInstance().releaseWriteLock();
    }
    DataNodeDevicePathCache.getInstance().cleanUp();
    return status;
  }

  @SuppressWarnings("squid:S2142") // ignore Either re-interrupt this method or rethrow
  @Override
  public TSStatus stopAndClearDataNode() {
    TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    LOGGER.info(DataNodeMiscMessages.EXECUTE_STOP_AND_CLEAR);

    // kill the datanode process 30 seconds later
    // because datanode process cannot exit normally for the reason of InterruptedException
    new Thread(
            () -> {
              try {
                TimeUnit.SECONDS.sleep(30);
              } catch (InterruptedException e) {
                LOGGER.warn(DataNodeMiscMessages.INTERRUPTED_STOP_AND_CLEAR);
              } finally {
                LOGGER.info(
                    DataNodeMiscMessages
                        .MISC_LOG_EXECUTING_SYSTEM_EXIT_0_IN_STOPANDCLEARDATANODE_RPC_METHOD_647927C6);
                System.exit(0);
              }
            })
        .start();

    try {
      DataNode.getInstance().stop();
      status.setMessage(DataNodeMiscMessages.STOP_AND_CLEAR_DATA_NODE_SUCCEED);
      DataNode.getInstance().deleteDataNodeSystemProperties();
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.STOP_AND_CLEAR_ERROR, e);
      status.setCode(TSStatusCode.DATANODE_STOP_ERROR.getStatusCode());
      status.setMessage(e.getMessage());
    }
    return status;
  }

  @Override
  public TSStatus insertRecord(TSInsertRecordReq req) throws TException {
    try {
      InsertRowStatement statement = StatementGenerator.createStatement(req);
      SessionInfo sessionInfo =
          new SessionInfo(
                  0,
                  new UserEntity(
                      AuthorityChecker.SUPER_USER_ID,
                      AuthorityChecker.SUPER_USER,
                      IoTDBDescriptor.getInstance().getConfig().getInternalAddress()),
                  ZoneId.systemDefault())
              .setInternalDatabaseSession(true);

      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement, queryId, sessionInfo, "", partitionFetcher, schemaFetcher);
      return result.status;
    } catch (IllegalPathException | QueryProcessException e) {
      return onIoTDBException(e, OperationType.INSERT_RECORD, e.getErrorCode());
    }
  }

  @Override
  public TSStatus writeAuditLog(TAuditLogReq req) {
    AuditLogFields fields =
        new AuditLogFields(
            req.getUserId(),
            req.getUsername(),
            req.getCliHostname(),
            AuditEventType.valueOf(req.getAuditEventType()),
            AuditLogOperation.valueOf(req.getOperationType()),
            PrivilegeType.valueOf(req.getPrivilegeType()),
            req.isResult(),
            req.getDatabase(),
            req.getSqlString());
    try {
      DNAuditLogger.getInstance().logFromCN(fields, req.getLog(), req.getCnId());
    } catch (IllegalPathException e) {
      return onIoTDBException(e, OperationType.WRITE_AUDIT_LOG, e.getErrorCode());
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  public void handleClientExit() {
    // Do nothing
  }

  // ====================================================
  // Data Partition Table Integrity Check Implementation
  // ====================================================

  private volatile DataPartitionTableGenerator currentGenerator;
  private volatile CompletableFuture<Void> currentGeneratorFuture;
  private volatile long currentTaskId = 0;

  @Override
  public TGetEarliestTimeslotsResp getEarliestTimeslots() {
    TGetEarliestTimeslotsResp resp = new TGetEarliestTimeslotsResp();

    try {
      Map<String, Long> earliestTimeslots = new ConcurrentHashMap<>();
      processDataRegionForEarliestTimeslots(earliestTimeslots);

      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      resp.setDatabaseToEarliestTimeslot(earliestTimeslots);

      LOGGER.info(DataNodeMiscMessages.RETRIEVED_EARLIEST_TIMESLOTS, earliestTimeslots.size());
    } catch (Exception e) {
      LOGGER.error(DataNodeMiscMessages.FAILED_GET_EARLIEST_TIMESLOTS, e);
      resp.setStatus(
          onIoTDBException(
              e,
              OperationType.GET_EARLIEST_TIMESLOTS,
              TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
    }

    return resp;
  }

  @Override
  public TGenerateDataPartitionTableResp generateDataPartitionTable(
      TGenerateDataPartitionTableReq req) {
    TGenerateDataPartitionTableResp resp = new TGenerateDataPartitionTableResp();

    try {
      // Check if there's already a task in the progress
      final DataPartitionTableGenerator runningGenerator = currentGenerator;
      if (runningGenerator != null
          && runningGenerator.getStatus() == DataPartitionTableGenerator.TaskStatus.IN_PROGRESS) {
        resp.setErrorCode(DataPartitionTableGeneratorState.IN_PROGRESS.getCode());
        resp.setMessage(
            String.format(
                DataNodeMiscMessages.DATA_PARTITION_TABLE_GENERATION_ALREADY_IN_PROGRESS_FMT,
                runningGenerator.getProgress() * 100));
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
        return resp;
      }

      // Create generator for all data directories
      int seriesSlotNum = IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionSlotNum();
      String seriesPartitionExecutorClass =
          IoTDBDescriptor.getInstance().getConfig().getSeriesPartitionExecutorClass();

      final ExecutorService partitionTableRecoverExecutor =
          new WrappedThreadPoolExecutor(
              0,
              IoTDBDescriptor.getInstance().getConfig().getPartitionTableRecoverWorkerNum(),
              0L,
              TimeUnit.SECONDS,
              new ArrayBlockingQueue<>(
                  IoTDBDescriptor.getInstance().getConfig().getPartitionTableRecoverWorkerNum()),
              new IoTThreadFactory(ThreadName.DATA_PARTITION_RECOVER_PARALLEL_POOL.getName()),
              ThreadName.DATA_PARTITION_RECOVER_PARALLEL_POOL.getName(),
              new ThreadPoolExecutor.CallerRunsPolicy());

      final DataPartitionTableGenerator generator =
          new DataPartitionTableGenerator(
              partitionTableRecoverExecutor,
              req.getDatabases(),
              seriesSlotNum,
              seriesPartitionExecutorClass);
      currentGenerator = generator;
      currentTaskId = System.currentTimeMillis();

      // Start generation synchronously for now to return the data partition table immediately
      currentGeneratorFuture = generator.startGeneration();
      parseGenerationStatus(resp, generator);
    } catch (Exception e) {
      LOGGER.error(DataNodeMiscMessages.FAILED_GENERATE_DATA_PARTITION_TABLE, e);
      resp.setStatus(
          onIoTDBException(
              e,
              OperationType.GENERATE_DATA_PARTITION_TABLE,
              TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
    }

    return resp;
  }

  @Override
  public TGenerateDataPartitionTableHeartbeatResp generateDataPartitionTableHeartbeat(
      TGenerateDataPartitionTableReq req) {
    TGenerateDataPartitionTableHeartbeatResp resp = new TGenerateDataPartitionTableHeartbeatResp();
    // Must be lower than the RPC request timeout, in milliseconds
    final long timeoutMs = 50000;
    // Set default value
    resp.setDatabaseScopedDataPartitionTables(Collections.emptyList());
    try {
      // To resolve this situation that the DataNode is registered and didn't request
      // generateDataPartitionTable interface yet.
      CompletableFuture<Void> generatorFuture = currentGeneratorFuture;
      DataPartitionTableGenerator generator = currentGenerator;
      if (generatorFuture == null || generator == null) {
        generateDataPartitionTable(req);
        generatorFuture = currentGeneratorFuture;
        generator = currentGenerator;
        if (generatorFuture == null || generator == null) {
          resp.setErrorCode(DataPartitionTableGeneratorState.UNKNOWN.getCode());
          resp.setMessage(DataNodeMiscMessages.NO_DATA_PARTITION_TABLE_GENERATION_TASK_FOUND);
          resp.setStatus(RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
          return resp;
        }
      }

      try {
        generatorFuture.get(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (TimeoutException e) {
        parseGenerationStatus(resp, generator);
        return resp;
      }

      parseGenerationStatus(resp, generator);
      if (generator.getStatus().equals(DataPartitionTableGenerator.TaskStatus.COMPLETED)) {
        boolean success = false;
        List<DatabaseScopedDataPartitionTable> databaseScopedDataPartitionTableList =
            new ArrayList<>();
        Map<String, DataPartitionTable> dataPartitionTableMap =
            generator.getDatabasePartitionTableMap();
        if (!dataPartitionTableMap.isEmpty()) {
          for (Map.Entry<String, DataPartitionTable> entry : dataPartitionTableMap.entrySet()) {
            String database = entry.getKey();
            DataPartitionTable dataPartitionTable = entry.getValue();
            if (!StringUtils.isEmpty(database) && dataPartitionTable != null) {
              DatabaseScopedDataPartitionTable databaseScopedDataPartitionTable =
                  new DatabaseScopedDataPartitionTable(database, dataPartitionTable);
              databaseScopedDataPartitionTableList.add(databaseScopedDataPartitionTable);
              success = true;
            }
          }
        }

        if (success) {
          List<ByteBuffer> result =
              serializeDatabaseScopedTableList(databaseScopedDataPartitionTableList);
          resp.setDatabaseScopedDataPartitionTables(result);

          // Clear current generator
          currentGenerator = null;
        }
      }
    } catch (Exception e) {
      LOGGER.error(DataNodeMiscMessages.FAILED_CHECK_DATA_PARTITION_TABLE_STATUS, e);
      resp.setStatus(
          onIoTDBException(
              e,
              OperationType.CHECK_DATA_PARTITION_TABLE_STATUS,
              TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
    }
    return resp;
  }

  @Override
  public TGetDataPartitionTableGeneratorProgressResp getDataPartitionTableGeneratorProgress() {
    TGetDataPartitionTableGeneratorProgressResp resp =
        new TGetDataPartitionTableGeneratorProgressResp();
    final DataPartitionTableGenerator generator = currentGenerator;

    if (generator == null) {
      resp.setErrorCode(DataPartitionTableGeneratorState.UNKNOWN.getCode());
      resp.setProgress(0.0);
      resp.setMessage(PipeMessages.MESSAGE_NO_DATAPARTITIONTABLE_GENERATION_TASK_FOUND_4414BE55);
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      return resp;
    }

    switch (generator.getStatus()) {
      case IN_PROGRESS:
        resp.setErrorCode(DataPartitionTableGeneratorState.IN_PROGRESS.getCode());
        resp.setProgress(generator.getProgress());
        resp.setMessage(
            String.format(
                PipeMessages.MESSAGE_DATAPARTITIONTABLE_GENERATION_IN_PROGRESS_ARGPCTPCT_F433CBA8,
                generator.getProgress() * 100));
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
        break;
      case COMPLETED:
        resp.setErrorCode(DataPartitionTableGeneratorState.SUCCESS.getCode());
        resp.setProgress(1.0);
        resp.setMessage(
            PipeMessages.MESSAGE_DATAPARTITIONTABLE_GENERATION_COMPLETED_SUCCESSFULLY_E076E3B2);
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
        break;
      case FAILED:
        resp.setErrorCode(DataPartitionTableGeneratorState.FAILED.getCode());
        resp.setProgress(generator.getProgress());
        resp.setMessage(
            PipeMessages.MESSAGE_DATAPARTITIONTABLE_GENERATION_FAILED_D85CD23A
                + generator.getErrorMessage());
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
        break;
      default:
        resp.setErrorCode(DataPartitionTableGeneratorState.UNKNOWN.getCode());
        resp.setProgress(generator.getProgress());
        resp.setMessage(PipeMessages.MESSAGE_UNKNOWN_TASK_STATUS_E05D98F0 + generator.getStatus());
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
        break;
    }
    return resp;
  }

  private void parseGenerationStatus(Object resp, DataPartitionTableGenerator generator) {
    switch (generator.getStatus()) {
      case IN_PROGRESS:
        setResponseFields(
            resp,
            DataPartitionTableGeneratorState.IN_PROGRESS.getCode(),
            String.format(
                DataNodeMiscMessages.DATA_PARTITION_TABLE_GENERATION_IN_PROGRESS_FMT,
                generator.getProgress() * 100),
            generator.getProgress(),
            RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
        LOGGER.info(
            String.format(
                DataNodeMiscMessages.DATA_PARTITION_TABLE_GENERATION_WITH_TASK_ID_IN_PROGRESS_FMT,
                currentTaskId,
                generator.getProgress() * 100));
        break;
      case COMPLETED:
        setResponseFields(
            resp,
            DataPartitionTableGeneratorState.SUCCESS.getCode(),
            DataNodeMiscMessages.DATA_PARTITION_TABLE_GENERATION_COMPLETED_SUCCESSFULLY,
            1.0,
            RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
        LOGGER.info(DataNodeMiscMessages.DATA_PARTITION_TABLE_COMPLETED, currentTaskId);
        break;
      case FAILED:
        setResponseFields(
            resp,
            DataPartitionTableGeneratorState.FAILED.getCode(),
            String.format(
                DataNodeMiscMessages.DATA_PARTITION_TABLE_GENERATION_FAILED_FMT,
                generator.getErrorMessage()),
            generator.getProgress(),
            RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
        LOGGER.info(DataNodeMiscMessages.DATA_PARTITION_TABLE_FAILED, currentTaskId);
        break;
      default:
        setResponseFields(
            resp,
            DataPartitionTableGeneratorState.UNKNOWN.getCode(),
            String.format(
                DataNodeMiscMessages.EXCEPTION_UNKNOWN_TASK_STATUS_ARG_62ED14CA,
                Objects.toString(generator.getStatus())),
            generator.getProgress(),
            RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR));
        LOGGER.info(DataNodeMiscMessages.DATA_PARTITION_TABLE_FAILED, currentTaskId);
        break;
    }
  }

  private void setResponseFields(
      Object resp, int errorCode, String message, double progress, TSStatus status) {
    if (resp instanceof TGenerateDataPartitionTableResp) {
      ((TGenerateDataPartitionTableResp) resp).setErrorCode(errorCode);
      ((TGenerateDataPartitionTableResp) resp).setMessage(message);
      ((TGenerateDataPartitionTableResp) resp).setStatus(status);
    } else if (resp instanceof TGenerateDataPartitionTableHeartbeatResp) {
      ((TGenerateDataPartitionTableHeartbeatResp) resp).setErrorCode(errorCode);
      ((TGenerateDataPartitionTableHeartbeatResp) resp).setMessage(message);
      ((TGenerateDataPartitionTableHeartbeatResp) resp).setProgress(progress);
      ((TGenerateDataPartitionTableHeartbeatResp) resp).setStatus(status);
    }
  }

  /**
   * Scan the seq and unseq directory on every data region, then compute the earliest time slot id
   * of database
   */
  private void processDataRegionForEarliestTimeslots(Map<String, Long> earliestTimeslots) {
    final Set<String> ignoreDatabase =
        new HashSet<String>() {
          {
            add("root.__audit");
            add("root.__system");
          }
        };
    List<CompletableFuture<Void>> futures = new ArrayList<>();
    final ExecutorService findEarliestTimeSlotExecutor =
        new WrappedThreadPoolExecutor(
            0,
            IoTDBDescriptor.getInstance().getConfig().getPartitionTableRecoverWorkerNum(),
            0L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(
                IoTDBDescriptor.getInstance().getConfig().getPartitionTableRecoverWorkerNum()),
            new IoTThreadFactory(ThreadName.FIND_EARLIEST_TIME_SLOT_PARALLEL_POOL.getName()),
            ThreadName.FIND_EARLIEST_TIME_SLOT_PARALLEL_POOL.getName(),
            new ThreadPoolExecutor.CallerRunsPolicy());

    try {
      for (DataRegion dataRegion : StorageEngine.getInstance().getAllDataRegions()) {
        CompletableFuture<Void> regionFuture =
            CompletableFuture.runAsync(
                () -> {
                  TsFileManager tsFileManager = dataRegion.getTsFileManager();
                  String databaseName = dataRegion.getDatabaseName();
                  if (ignoreDatabase.contains(databaseName)) {
                    return;
                  }

                  Set<Long> timePartitionIds = tsFileManager.getTimePartitions();
                  if (timePartitionIds.isEmpty()) {
                    return;
                  }
                  final long earliestTimeSlotId = Collections.min(timePartitionIds);
                  earliestTimeslots.compute(
                      databaseName,
                      (k, v) -> v == null ? earliestTimeSlotId : Math.min(earliestTimeSlotId, v));
                },
                findEarliestTimeSlotExecutor);
        futures.add(regionFuture);
      }

      // Wait for all tasks to complete
      CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
    } finally {
      findEarliestTimeSlotExecutor.shutdown();
    }
    LOGGER.info(DataNodeMiscMessages.PROCESS_DATA_DIR_COMPLETED);
  }

  private long findEarliestTimeslotInFiles(
      List<TsFileResource> seqTsFileList, long earliestTimeSlotId) {
    for (TsFileResource tsFileResource : seqTsFileList) {
      long timeSlotId = tsFileResource.getTsFileID().timePartitionId;
      earliestTimeSlotId =
          earliestTimeSlotId == Long.MIN_VALUE
              ? timeSlotId
              : Math.min(earliestTimeSlotId, timeSlotId);
    }

    return earliestTimeSlotId;
  }

  private List<ByteBuffer> serializeDatabaseScopedTableList(
      List<DatabaseScopedDataPartitionTable> list) {
    if (list == null || list.isEmpty()) {
      return Collections.emptyList();
    }

    List<ByteBuffer> result = new ArrayList<>(list.size());

    for (DatabaseScopedDataPartitionTable table : list) {
      try (PublicBAOS baos = new PublicBAOS();
          DataOutputStream oos = new DataOutputStream(baos)) {
        TTransport transport = new TIOStreamTransport(oos);
        TBinaryProtocol protocol = new TBinaryProtocol(transport);
        table.serialize(oos, protocol);
        result.add(ByteBuffer.wrap(baos.getBuf(), 0, baos.size()));
      } catch (IOException | TException e) {
        LOGGER.error(
            DataNodeMiscMessages
                .MISC_LOG_FAILED_TO_SERIALIZE_DATABASESCOPEDDATAPARTITIONTABLE_FOR_2EFDD270,
            table.getDatabase(),
            e);
      }
    }

    return result;
  }

  public void setConsensusWaitTimeoutSeconds(long consensusWaitTimeoutSeconds) {
    this.consensusWaitTimeoutSeconds = consensusWaitTimeoutSeconds;
  }
}
