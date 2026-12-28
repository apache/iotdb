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

import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.common.rpc.thrift.Model;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeConfiguration;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.table.ColumnNotExistsException;
import org.apache.iotdb.commons.exception.table.TableNotExistsException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathDeserializeUtil;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeRPCMessageConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.datastructure.visibility.VisibilityUtils;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.schema.table.AlterOrDropTableOperationType;
import org.apache.iotdb.commons.schema.table.TableNodeStatus;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchemaUtil;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.schema.view.viewExpression.ViewExpression;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.read.pipe.task.ShowPipePlanV2;
import org.apache.iotdb.confignode.consensus.request.write.ainode.RemoveAINodePlan;
import org.apache.iotdb.confignode.consensus.request.write.auth.AuthorPlan;
import org.apache.iotdb.confignode.consensus.request.write.confignode.RemoveConfigNodePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTTLPlan;
import org.apache.iotdb.confignode.consensus.request.write.datanode.RemoveDataNodePlan;
import org.apache.iotdb.confignode.consensus.request.write.procedure.UpdateProcedurePlan;
import org.apache.iotdb.confignode.consensus.request.write.region.CreateRegionGroupsPlan;
import org.apache.iotdb.confignode.consensus.response.pipe.task.PipeTableResp;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionCoordinator;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.procedure.PartitionTableAutoCleaner;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.ProcedureExecutor;
import org.apache.iotdb.confignode.procedure.ProcedureMetrics;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.env.RegionMaintainHandler;
import org.apache.iotdb.confignode.procedure.env.RemoveDataNodeHandler;
import org.apache.iotdb.confignode.procedure.impl.StateMachineProcedure;
import org.apache.iotdb.confignode.procedure.impl.cq.CreateCQProcedure;
import org.apache.iotdb.confignode.procedure.impl.node.AddConfigNodeProcedure;
import org.apache.iotdb.confignode.procedure.impl.node.RemoveAINodeProcedure;
import org.apache.iotdb.confignode.procedure.impl.node.RemoveConfigNodeProcedure;
import org.apache.iotdb.confignode.procedure.impl.node.RemoveDataNodesProcedure;
import org.apache.iotdb.confignode.procedure.impl.partition.DataPartitionTableIntegrityCheckProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.AbstractOperatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.plugin.CreatePipePluginProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.plugin.DropPipePluginProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.runtime.PipeHandleLeaderChangeProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.runtime.PipeHandleMetaChangeProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.runtime.PipeMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.AlterPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.CreatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.DropPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.StartPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.StopPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.region.AddRegionPeerProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.CreateRegionGroupsProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.ReconstructRegionProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.RegionMigrateProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.RegionMigrationPlan;
import org.apache.iotdb.confignode.procedure.impl.region.RegionOperationProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.RemoveRegionPeerProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.AlterEncodingCompressorProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.AlterLogicalViewProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.AlterTimeSeriesDataTypeProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.DeactivateTemplateProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.DeleteDatabaseProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.DeleteLogicalViewProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.DeleteTimeSeriesProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.SchemaUtils;
import org.apache.iotdb.confignode.procedure.impl.schema.SetTTLProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.SetTemplateProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.UnsetTemplateProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.AbstractAlterOrDropTableProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.AddTableColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.AlterTableColumnDataTypeProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.CreateTableProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DeleteDevicesProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DropTableColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DropTableProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.RenameTableColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.RenameTableProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.SetTableColumnPropertiesProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.SetTablePropertiesProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.AddViewColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.CreateTableViewProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.DropViewColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.DropViewProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.RenameViewColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.RenameViewProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.SetViewPropertiesProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.CreateConsumerProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.DropConsumerProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.CommitProgressSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.ConsumerGroupMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.runtime.SubscriptionHandleLeaderChangeProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.subscription.CreateSubscriptionProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.subscription.DropSubscriptionProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.AlterTopicProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.CreateTopicProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.DropTopicProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.runtime.TopicMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.sync.AuthOperationProcedure;
import org.apache.iotdb.confignode.procedure.impl.testonly.AddNeverFinishSubProcedureProcedure;
import org.apache.iotdb.confignode.procedure.impl.testonly.CreateManyDatabasesProcedure;
import org.apache.iotdb.confignode.procedure.impl.trigger.CreateTriggerProcedure;
import org.apache.iotdb.confignode.procedure.impl.trigger.DropTriggerProcedure;
import org.apache.iotdb.confignode.procedure.scheduler.ProcedureScheduler;
import org.apache.iotdb.confignode.procedure.scheduler.SimpleProcedureScheduler;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.confignode.procedure.store.ConfigProcedureStore;
import org.apache.iotdb.confignode.procedure.store.IProcedureStore;
import org.apache.iotdb.confignode.procedure.store.ProcedureFactory;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.confignode.rpc.thrift.TAlterLogicalViewReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TAlterTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TAutoSyncViewColumnsFailure;
import org.apache.iotdb.confignode.rpc.thrift.TAutoSyncViewColumnsReq;
import org.apache.iotdb.confignode.rpc.thrift.TAutoSyncViewColumnsResp;
import org.apache.iotdb.confignode.rpc.thrift.TCloseConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TConfigNodeRegisterReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateCQReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteLogicalViewReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTableDeviceReq;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTableDeviceResp;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTimeSeriesProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipePluginReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropTableProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TExtendRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TMigrateRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TPipeProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TReconstructRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TRemoveRegionReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeProceduresReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeProceduresResp;
import org.apache.iotdb.confignode.rpc.thrift.TSubscribeReq;
import org.apache.iotdb.confignode.rpc.thrift.TUnsubscribeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.mpp.rpc.thrift.TDropTableModProgress;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.apache.ratis.util.AutoCloseableLock;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class ProcedureManager {

  /** Tracks whether a metadata DDL operation actually created, found, or reused a procedure. */
  static final class ProcedureSubmissionTracker {
    private boolean submitted;

    void markSubmitted() {
      submitted = true;
    }

    boolean isSubmitted() {
      return submitted;
    }
  }

  private static final Predicate<Procedure<?>> RETAIN_NONE = procedure -> false;
  private static final Logger LOGGER = LoggerFactory.getLogger(ProcedureManager.class);

  public record PipeOperationSubmissionResult(TSStatus status, boolean submitted) {}

  private static final ConfigNodeConfig CONFIG_NODE_CONFIG =
      ConfigNodeDescriptor.getInstance().getConf();
  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();

  public static final long PROCEDURE_WAIT_TIME_OUT = COMMON_CONFIG.getDnConnectionTimeoutInMS();
  // Leave time for the DataNode to receive the timeout status before its ConfigNode RPC times out.
  public static final long PIPE_PROCEDURE_WAIT_TIME_OUT = PROCEDURE_WAIT_TIME_OUT * 2 / 3;
  public static final int PROCEDURE_WAIT_RETRY_TIMEOUT = 10;
  private static final String PROCEDURE_TIMEOUT_MESSAGE =
      ManagerMessages
          .EXCEPTION_TIMED_OUT_TO_WAIT_FOR_PROCEDURE_RETURN_THE_PROCEDURE_IS_STILL_RUNNING_AF871578;

  /** One addColumnForTree2TableViews call waits at most this long for its procedures to finish. */
  private static final long ADD_VIEW_COLUMN_WAIT_TIME_OUT_MS = 30_000L;

  /** How many times a request which overlapped with another task is submitted again. */
  private static final int OVERLAP_RETRY_ROUNDS = 4;

  /** How long a retry round waits for the overlapping task to finish before submitting again. */
  private static final long OVERLAP_RETRY_WAIT_MS = 2_000L;

  private final ConfigManager configManager;
  private ProcedureExecutor<ConfigNodeProcedureEnv> executor;
  private ProcedureScheduler scheduler;
  private IProcedureStore store;
  private ConfigNodeProcedureEnv env;

  private final long planSizeLimit;
  private ProcedureMetrics procedureMetrics;

  private final PartitionTableAutoCleaner partitionTableCleaner;

  private final ReentrantLock tableLock = new ReentrantLock();
  private final ReentrantLock pipeSubmissionLock = new ReentrantLock(true);

  public ProcedureManager(ConfigManager configManager, ProcedureInfo procedureInfo) {
    this.configManager = configManager;
    this.scheduler = new SimpleProcedureScheduler();
    this.store = new ConfigProcedureStore(configManager, procedureInfo);
    this.env = new ConfigNodeProcedureEnv(configManager, scheduler);
    this.executor = new ProcedureExecutor<>(env, store, scheduler);
    this.planSizeLimit =
        ConfigNodeDescriptor.getInstance()
                .getConf()
                .getConfigNodeRatisConsensusLogAppenderBufferSize()
            - IoTDBConstant.RAFT_LOG_BASIC_SIZE;
    this.procedureMetrics = new ProcedureMetrics(this);
    this.partitionTableCleaner = new PartitionTableAutoCleaner<>(configManager);
  }

  public void startExecutor() {
    startExecutor(null);
  }

  public void startExecutor(final Runnable beforeStartingWorkers) {
    if (!executor.isRunning()) {
      executor.init(CONFIG_NODE_CONFIG.getProcedureCoreWorkerThreadsCount());
      executor.startCompletedCleaner(
          CONFIG_NODE_CONFIG.getProcedureCompletedCleanInterval(),
          CONFIG_NODE_CONFIG.getProcedureCompletedEvictTTL(),
          getCompletedProcedureRetentionPredicate());
      executor.addInternalProcedure(partitionTableCleaner);
      store.start();
      if (beforeStartingWorkers != null) {
        beforeStartingWorkers.run();
      }
      executor.startWorkers();
      LOGGER.info(ManagerMessages.PROCEDUREMANAGER_IS_STARTED_SUCCESSFULLY);
    }
  }

  public void stopExecutor() {
    if (executor.isRunning()) {
      executor.stop();
      if (!executor.isRunning()) {
        executor.join();
        store.stop();
        LOGGER.info(ManagerMessages.PROCEDUREMANAGER_IS_STOPPED_SUCCESSFULLY);
      }
      executor.removeInternalProcedure(partitionTableCleaner);
    }
  }

  /**
   * Reload the completed-procedure cleaner with the current {@code
   * procedure_completed_clean_interval} and {@code procedure_completed_evict_ttl}. Only takes
   * effect on the running (leader) ConfigNode; on a follower the executor is stopped and the fresh
   * values are picked up when {@link #startExecutor} runs after the next leader switch.
   */
  public void updateCompletedProcedureCleaner() {
    if (executor.isRunning()) {
      executor.restartCompletedCleaner(
          CONFIG_NODE_CONFIG.getProcedureCompletedCleanInterval(),
          CONFIG_NODE_CONFIG.getProcedureCompletedEvictTTL(),
          getCompletedProcedureRetentionPredicate());
    }
  }

  /**
   * Returns the retention predicate passed to the completed-procedure cleaner. Expired completed
   * procedures for which the predicate returns {@code true} are retained instead of evicted.
   * Subclasses may override to keep procedure results still referenced by external state. The
   * predicate is invoked on the cleaner thread and must be thread-safe and must not throw.
   */
  protected Predicate<Procedure<?>> getCompletedProcedureRetentionPredicate() {
    return RETAIN_NONE;
  }

  public void updateTimeseriesDeletionExecutionIntervalMs(long intervalMs) {
    executor.updateTimeseriesDeletionExecutionIntervalMs(intervalMs);
  }

  public void updatePipeOperationExecutionIntervalMs(long intervalMs) {
    executor.updatePipeOperationExecutionIntervalMs(intervalMs);
  }

  public boolean isProcedureExecutionThread() {
    return ProcedureExecutor.isProcedureExecutionThread();
  }

  @TestOnly
  public TSStatus createManyDatabases() {
    this.executor.submitProcedure(new CreateManyDatabasesProcedure());
    return StatusUtils.OK;
  }

  @TestOnly
  public TSStatus testSubProcedure() {
    this.executor.submitProcedure(new AddNeverFinishSubProcedureProcedure());
    return StatusUtils.OK;
  }

  public TSStatus deleteDatabases(
      final List<TDatabaseSchema> deleteSgSchemaList, final boolean isGeneratedByPipe) {
    return deleteDatabases(deleteSgSchemaList, isGeneratedByPipe, PROCEDURE_WAIT_TIME_OUT);
  }

  public TSStatus deleteDatabases(
      final List<TDatabaseSchema> deleteSgSchemaList,
      final boolean isGeneratedByPipe,
      final long waitTimeout) {
    return deleteDatabases(deleteSgSchemaList, isGeneratedByPipe, waitTimeout, null);
  }

  public TSStatus deleteDatabases(
      final List<TDatabaseSchema> deleteSgSchemaList,
      final boolean isGeneratedByPipe,
      final long waitTimeout,
      final @Nullable String deletingTimeSeriesQueryId) {
    final List<DeleteDatabaseProcedure> procedures = new ArrayList<>();
    final long startCheckTimeForProcedures = System.currentTimeMillis();
    for (final TDatabaseSchema databaseSchema : deleteSgSchemaList) {
      final String database = databaseSchema.getName();
      boolean hasOverlappedTask = false;
      synchronized (this) {
        if (deletingTimeSeriesQueryId == null
            && hasPendingFullDatabaseTimeSeriesDeletion(database)) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        }
        while (executor.isRunning()
            && System.currentTimeMillis() - startCheckTimeForProcedures < waitTimeout) {
          final Pair<Long, Boolean> procedureIdDuplicatePair =
              checkDuplicateTableTask(
                  database,
                  null,
                  null,
                  null,
                  deletingTimeSeriesQueryId,
                  ProcedureType.DELETE_DATABASE_PROCEDURE);
          hasOverlappedTask = procedureIdDuplicatePair.getRight();

          if (Boolean.FALSE.equals(procedureIdDuplicatePair.getRight())) {
            DeleteDatabaseProcedure procedure =
                new DeleteDatabaseProcedure(databaseSchema, isGeneratedByPipe);
            this.executor.submitProcedure(procedure);
            procedures.add(procedure);
            break;
          }
          try {
            wait(PROCEDURE_WAIT_RETRY_TIMEOUT);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        if (hasOverlappedTask) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              String.format(
                  ManagerMessages
                      .EXCEPTION_SOME_OTHER_TASK_IS_OPERATING_TABLE_UNDER_THE_DATABASE_ARG_PLEASE_RETRY_AFTER_THE_PROCEDURE_FINISHES_7347FB95,
                  database));
        }
      }
    }
    List<TSStatus> results = new ArrayList<>(procedures.size());
    procedures.forEach(procedure -> results.add(waitingProcedureFinished(procedure, waitTimeout)));
    // Clear the previously deleted regions
    final PartitionManager partitionManager = getConfigManager().getPartitionManager();
    partitionManager.getRegionMaintainer().submit(partitionManager::maintainRegionReplicas);
    if (results.stream()
        .allMatch(result -> result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode())) {
      return StatusUtils.OK;
    } else {
      return RpcUtils.getStatus(results);
    }
  }

  public TSStatus alterEncodingCompressor(
      final String queryId,
      final PathPatternTree patternTree,
      final byte encoding,
      final byte compressor,
      final boolean ifExists,
      final boolean isGeneratedByPipe,
      final boolean mayAlterAudit) {
    AlterEncodingCompressorProcedure procedure = null;
    synchronized (this) {
      ProcedureType type;
      AlterEncodingCompressorProcedure alterEncodingCompressorProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (type == null || !type.equals(ProcedureType.ALTER_ENCODING_COMPRESSOR_PROCEDURE)) {
          continue;
        }
        alterEncodingCompressorProcedure = ((AlterEncodingCompressorProcedure) runningProcedure);
        if (queryId.equals(alterEncodingCompressorProcedure.getQueryId())) {
          procedure = alterEncodingCompressorProcedure;
          break;
        }
      }

      if (procedure == null) {
        procedure =
            new AlterEncodingCompressorProcedure(
                isGeneratedByPipe,
                queryId,
                patternTree,
                ifExists,
                encoding,
                compressor,
                mayAlterAudit);
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus deleteTimeSeries(
      String queryId,
      PathPatternTree patternTree,
      boolean isGeneratedByPipe,
      boolean mayDeleteAudit) {
    DeleteTimeSeriesProcedure procedure;
    synchronized (this) {
      if (!executor.isRunning()) {
        return RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP);
      }
      final Optional<DeleteTimeSeriesProcedure> duplicate =
          findDuplicateTimeSeriesDeletion(queryId);
      if (duplicate.isPresent()) {
        procedure = duplicate.get();
      } else {
        final TSStatus status = checkTimeSeriesDeletionTaskAvailability(patternTree);
        if (status != null) {
          return status;
        }
        procedure = null;
      }
    }

    if (procedure == null) {
      TSStatus precheckStatus = null;
      try {
        precheckTimeSeriesDeletionTarget(patternTree, mayDeleteAudit);
      } catch (MetadataException e) {
        precheckStatus = RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }

      synchronized (this) {
        if (!executor.isRunning()) {
          return RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP);
        }
        final Optional<DeleteTimeSeriesProcedure> duplicate =
            findDuplicateTimeSeriesDeletion(queryId);
        if (duplicate.isPresent()) {
          procedure = duplicate.get();
        } else if (precheckStatus != null) {
          final TSStatus overlapStatus = checkTimeSeriesDeletionTaskOverlap(patternTree);
          if (overlapStatus != null) {
            return overlapStatus;
          }
          return precheckStatus;
        } else {
          final TSStatus status = checkTimeSeriesDeletionTaskAvailability(patternTree);
          if (status != null) {
            return status;
          }
          procedure =
              new DeleteTimeSeriesProcedure(
                  queryId, patternTree, isGeneratedByPipe, mayDeleteAudit);
          try {
            executor.submitProcedureAndPersist(procedure);
          } catch (Exception e) {
            return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
          }
        }
      }
    }

    if (isGeneratedByPipe) {
      return waitingProcedureFinished(procedure, PROCEDURE_WAIT_TIME_OUT << 1);
    }
    return waitForSchemaDeletionIfEnabled(
        procedure,
        RpcUtils.getStatus(
            TSStatusCode.SUCCESS_STATUS,
            String.format(
                ManagerMessages
                    .MESSAGE_TIMESERIES_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_USE_SHOW_DELETE_TIMESERIES_PROGRESS_TO_CHECK_ITS_PROGRESS_75958076,
                procedure.getProcId())));
  }

  private Optional<DeleteTimeSeriesProcedure> findDuplicateTimeSeriesDeletion(String queryId) {
    return snapshotProcedures().stream()
        .filter(p -> p instanceof DeleteTimeSeriesProcedure)
        .map(p -> (DeleteTimeSeriesProcedure) p)
        .filter(p -> queryId.equals(p.getQueryId()))
        .findFirst();
  }

  private TSStatus checkTimeSeriesDeletionTaskAvailability(PathPatternTree patternTree) {
    final TSStatus overlapStatus = checkTimeSeriesDeletionTaskOverlap(patternTree);
    if (overlapStatus != null) {
      return overlapStatus;
    }
    final int waiting = executor.getDeleteTimeSeriesScheduler().getWaitingTaskCount();
    if (waiting >= CONFIG_NODE_CONFIG.getTimeseriesDeletionQueueCapacity()) {
      return RpcUtils.getStatus(
          TSStatusCode.WRITE_PROCESS_REJECT,
          String.format(
              ManagerMessages
                  .MESSAGE_THE_ASYNCHRONOUS_TIMESERIES_DELETION_QUEUE_IS_FULL_ARG_WAITING_TASKS_RETRY_LATER_93F6F407,
              waiting));
    }
    return null;
  }

  private TSStatus checkTimeSeriesDeletionTaskOverlap(PathPatternTree patternTree) {
    if (executor.getProcedures().values().stream()
        .filter(p -> p instanceof DeleteTimeSeriesProcedure)
        .map(p -> (DeleteTimeSeriesProcedure) p)
        .anyMatch(p -> patternTree.isOverlapWith(p.getPatternTree()))) {
      return RpcUtils.getStatus(
          TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
          ManagerMessages
              .MESSAGE_SOME_OTHER_ASYNCHRONOUS_TASK_IS_DELETING_TARGET_TIMESERIES_USE_SHOW_DELETE_TIMESERIES_PROGRESS_TO_CHECK_ITS_PROGRESS_AND_RETRY_LATER_A799B41E);
    }
    return null;
  }

  protected void precheckTimeSeriesDeletionTarget(
      PathPatternTree patternTree, boolean mayDeleteAudit) throws MetadataException {
    SchemaUtils.checkTimeSeriesDeletionTarget(configManager, patternTree, mayDeleteAudit);
  }

  public List<TDeleteTimeSeriesProcedureInfo> getDeleteTimeSeriesProcedures() {
    final Map<Long, DeleteTimeSeriesProcedure> procedures = new HashMap<>();
    snapshotProcedures().stream()
        .filter(p -> p instanceof DeleteTimeSeriesProcedure)
        .map(p -> (DeleteTimeSeriesProcedure) p)
        .forEach(p -> procedures.put(p.getProcId(), p));
    procedures.values().stream()
        .filter(procedure -> !procedure.isFinished() || procedure.hasPendingCleanup())
        .forEach(DeleteTimeSeriesProcedure::updateModFileProgress);
    return procedures.values().stream()
        .sorted(Comparator.comparingLong(Procedure::getProcId))
        .map(
            p -> {
              // A terminal in-memory state precedes its final store update and root cleanup.
              final boolean finished = executor.isCompleted(p.getProcId());
              final TDeleteTimeSeriesProcedureInfo info =
                  new TDeleteTimeSeriesProcedureInfo(
                      p.getProcId(),
                      p.getQueryId(),
                      p.getPatternTree().getAllPathPatterns().toString(),
                      finished
                          ? p.getState().name()
                          : executor.getDeleteTimeSeriesScheduler().isQueued(p.getProcId())
                              ? "QUEUED"
                              : "RUNNING",
                      !finished && p.isFinished() ? "FINALIZING" : p.getDeleteProgress());
              if (p.hasException()) {
                if (p.getException().getCause() instanceof IoTDBException) {
                  final IoTDBException failure = (IoTDBException) p.getException().getCause();
                  info.setErrorMessage(failure.getErrorCode() + ": " + failure.getMessage());
                } else {
                  info.setErrorMessage(
                      TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
                          + ": "
                          + p.getException().getMessage());
                }
              }
              final TDropTableModProgress modProgress = p.getModFileProgress();
              if (modProgress != null) {
                info.setWrittenModFileCount(modProgress.getWrittenModFileCount());
                if (modProgress.isSetRemainingModFileCount()) {
                  info.setRemainingModFileCount(modProgress.getRemainingModFileCount());
                }
              }
              if (p.isSuccess()) {
                info.setRemainingModFileCount(0);
              }
              return info;
            })
        .collect(Collectors.toList());
  }

  public boolean hasPendingFullDatabaseTimeSeriesDeletion(final String database) {
    return executor.getProcedures().values().stream()
        .filter(DeleteTimeSeriesProcedure.class::isInstance)
        .map(DeleteTimeSeriesProcedure.class::cast)
        .anyMatch(procedure -> procedure.deletesDatabase(database));
  }

  private boolean hasOtherPendingFullDatabaseTimeSeriesDeletion(
      final String database, final String queryId, final ProcedureType thisType) {
    final String qualifiedDatabase = PathUtils.qualifyDatabaseName(database);
    return executor.getProcedures().values().stream()
        .filter(DeleteTimeSeriesProcedure.class::isInstance)
        .map(DeleteTimeSeriesProcedure.class::cast)
        .anyMatch(
            procedure ->
                procedure.deletesDatabase(qualifiedDatabase)
                    && !(thisType == ProcedureType.DELETE_DATABASE_PROCEDURE
                        && Objects.equals(queryId, procedure.getQueryId())));
  }

  public TSStatus deleteLogicalView(TDeleteLogicalViewReq req) {
    String queryId = req.getQueryId();
    PathPatternTree patternTree =
        PathPatternTree.deserialize(ByteBuffer.wrap(req.getPathPatternTree()));
    DeleteLogicalViewProcedure procedure = null;
    synchronized (this) {
      boolean hasOverlappedTask = false;
      ProcedureType type;
      DeleteLogicalViewProcedure deleteLogicalViewProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (type == null || !type.equals(ProcedureType.DELETE_LOGICAL_VIEW_PROCEDURE)) {
          continue;
        }
        deleteLogicalViewProcedure = ((DeleteLogicalViewProcedure) runningProcedure);
        if (queryId.equals(deleteLogicalViewProcedure.getQueryId())) {
          procedure = deleteLogicalViewProcedure;
          break;
        }
        if (patternTree.isOverlapWith(deleteLogicalViewProcedure.getPatternTree())) {
          hasOverlappedTask = true;
          break;
        }
      }

      if (procedure == null) {
        if (hasOverlappedTask) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              ManagerMessages.EXCEPTION_SOME_OTHER_TASK_IS_DELETING_SOME_TARGET_VIEWS_445DE100);
        }
        procedure =
            new DeleteLogicalViewProcedure(
                queryId, patternTree, req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe());
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus alterLogicalView(final TAlterLogicalViewReq req) {
    final String queryId = req.getQueryId();
    final ByteBuffer byteBuffer = ByteBuffer.wrap(req.getViewBinary());
    final Map<PartialPath, ViewExpression> viewPathToSourceMap = new HashMap<>();
    final int size = byteBuffer.getInt();
    PartialPath path;
    ViewExpression viewExpression;
    for (int i = 0; i < size; i++) {
      path = (PartialPath) PathDeserializeUtil.deserialize(byteBuffer);
      viewExpression = ViewExpression.deserialize(byteBuffer);
      viewPathToSourceMap.put(path, viewExpression);
    }

    AlterLogicalViewProcedure procedure = null;
    synchronized (this) {
      ProcedureType type;
      AlterLogicalViewProcedure alterLogicalViewProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (type == null || !type.equals(ProcedureType.ALTER_LOGICAL_VIEW_PROCEDURE)) {
          continue;
        }
        alterLogicalViewProcedure = ((AlterLogicalViewProcedure) runningProcedure);
        if (queryId.equals(alterLogicalViewProcedure.getQueryId())) {
          procedure = alterLogicalViewProcedure;
          break;
        }
      }

      if (procedure == null) {
        procedure =
            new AlterLogicalViewProcedure(
                queryId,
                viewPathToSourceMap,
                req.isSetIsGeneratedByPipe() && req.isIsGeneratedByPipe());
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus alterTimeSeriesDataType(
      final String queryId,
      final MeasurementPath measurementPath,
      final byte operationType,
      final TSDataType tsDataType,
      final boolean isGeneratedByPipe) {
    AlterTimeSeriesDataTypeProcedure procedure;
    synchronized (this) {
      procedure =
          new AlterTimeSeriesDataTypeProcedure(
              queryId, measurementPath, operationType, tsDataType, isGeneratedByPipe);
      this.executor.submitProcedure(procedure);
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus setSchemaTemplate(
      String queryId, String templateName, String templateSetPath, boolean isGeneratedByPipe) {
    SetTemplateProcedure procedure = null;
    synchronized (this) {
      boolean hasOverlappedTask = false;
      ProcedureType type;
      SetTemplateProcedure setTemplateProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (Objects.isNull(type)) {
          continue;
        }
        if (type.equals(ProcedureType.SET_TEMPLATE_PROCEDURE)) {
          setTemplateProcedure = (SetTemplateProcedure) runningProcedure;
          if (queryId.equals(setTemplateProcedure.getQueryId())) {
            procedure = setTemplateProcedure;
            break;
          }
          if (templateSetPath.equals(setTemplateProcedure.getTemplateSetPath())) {
            hasOverlappedTask = true;
            break;
          }
        } else if (type.equals(ProcedureType.UNSET_TEMPLATE_PROCEDURE)) {
          // A path is set with one template at a time, so setting and unsetting the same path
          // overlap as well.
          if (templateSetPath.equals(
              ((UnsetTemplateProcedure) runningProcedure).getPath().getFullPath())) {
            hasOverlappedTask = true;
            break;
          }
        }
      }

      if (procedure == null) {
        if (hasOverlappedTask) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              String.format(
                  ProcedureMessages
                      .MESSAGE_SOME_OTHER_TASK_IS_SETTING_OR_UNSETTING_A_TEMPLATE_ON_TARGET_PATH_ARG_D4FEE38F,
                  templateSetPath));
        }
        procedure =
            new SetTemplateProcedure(queryId, templateName, templateSetPath, isGeneratedByPipe);
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus deactivateTemplate(
      String queryId, Map<PartialPath, List<Template>> templateSetInfo, boolean isGeneratedByPipe) {
    DeactivateTemplateProcedure procedure = null;
    synchronized (this) {
      boolean hasOverlappedTask = false;
      ProcedureType type;
      DeactivateTemplateProcedure deactivateTemplateProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (type == null || !type.equals(ProcedureType.DEACTIVATE_TEMPLATE_PROCEDURE)) {
          continue;
        }
        deactivateTemplateProcedure = (DeactivateTemplateProcedure) runningProcedure;
        if (queryId.equals(deactivateTemplateProcedure.getQueryId())) {
          procedure = deactivateTemplateProcedure;
          break;
        }
        for (PartialPath pattern : templateSetInfo.keySet()) {
          for (PartialPath existingPattern :
              deactivateTemplateProcedure.getTemplateSetInfo().keySet()) {
            if (pattern.overlapWith(existingPattern)) {
              hasOverlappedTask = true;
              break;
            }
          }
          if (hasOverlappedTask) {
            break;
          }
        }
        if (hasOverlappedTask) {
          break;
        }
      }

      if (procedure == null) {
        if (hasOverlappedTask) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              ManagerMessages
                  .EXCEPTION_SOME_OTHER_TASK_IS_DEACTIVATING_SOME_TARGET_TEMPLATE_FROM_TARGET_PATH_8E1EE9E6);
        }
        procedure = new DeactivateTemplateProcedure(queryId, templateSetInfo, isGeneratedByPipe);
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  public TSStatus unsetSchemaTemplate(
      String queryId, Template template, PartialPath path, boolean isGeneratedByPipe) {
    UnsetTemplateProcedure procedure = null;
    synchronized (this) {
      boolean hasOverlappedTask = false;
      ProcedureType type;
      UnsetTemplateProcedure unsetTemplateProcedure;
      for (Procedure<?> runningProcedure : executor.getProcedures().values()) {
        type = ProcedureFactory.getProcedureType(runningProcedure);
        if (Objects.isNull(type)) {
          continue;
        }
        if (type.equals(ProcedureType.UNSET_TEMPLATE_PROCEDURE)) {
          unsetTemplateProcedure = (UnsetTemplateProcedure) runningProcedure;
          if (queryId.equals(unsetTemplateProcedure.getQueryId())) {
            procedure = unsetTemplateProcedure;
            break;
          }
          if (template.getId() == unsetTemplateProcedure.getTemplateId()
              && path.equals(unsetTemplateProcedure.getPath())) {
            hasOverlappedTask = true;
            break;
          }
        } else if (type.equals(ProcedureType.SET_TEMPLATE_PROCEDURE)) {
          // A path is set with one template at a time, so setting and unsetting the same path
          // overlap as well.
          if (path.getFullPath()
              .equals(((SetTemplateProcedure) runningProcedure).getTemplateSetPath())) {
            hasOverlappedTask = true;
            break;
          }
        }
      }

      if (procedure == null) {
        if (hasOverlappedTask) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              String.format(
                  ProcedureMessages
                      .MESSAGE_SOME_OTHER_TASK_IS_SETTING_OR_UNSETTING_A_TEMPLATE_ON_TARGET_PATH_ARG_D4FEE38F,
                  path.getFullPath()));
        }
        procedure = new UnsetTemplateProcedure(queryId, template, path, isGeneratedByPipe);
        this.executor.submitProcedure(procedure);
      }
    }
    return waitingProcedureFinished(procedure);
  }

  /**
   * Generate an {@link AddConfigNodeProcedure}, and serially execute all the {@link
   * AddConfigNodeProcedure}s.
   */
  public void addConfigNode(TConfigNodeRegisterReq req) {
    final AddConfigNodeProcedure addConfigNodeProcedure =
        new AddConfigNodeProcedure(req.getConfigNodeLocation(), req.getVersionInfo());
    this.executor.submitProcedure(addConfigNodeProcedure);
  }

  /**
   * Generate a {@link RemoveConfigNodeProcedure}, and serially execute all the {@link
   * RemoveConfigNodeProcedure}s.
   */
  public void removeConfigNode(RemoveConfigNodePlan removeConfigNodePlan) {
    final RemoveConfigNodeProcedure removeConfigNodeProcedure =
        new RemoveConfigNodeProcedure(removeConfigNodePlan.getConfigNodeLocation());
    this.executor.submitProcedure(removeConfigNodeProcedure);
    LOGGER.info(
        ManagerMessages.SUBMIT_REMOVECONFIGNODEPROCEDURE_SUCCESSFULLY, removeConfigNodePlan);
  }

  /**
   * Generate {@link RemoveDataNodesProcedure}s, and serially execute all the {@link
   * RemoveDataNodesProcedure}s.
   */
  public boolean removeDataNode(RemoveDataNodePlan removeDataNodePlan) {
    Map<Integer, NodeStatus> nodeStatusMap = new HashMap<>();
    removeDataNodePlan
        .getDataNodeLocations()
        .forEach(
            datanode ->
                nodeStatusMap.put(
                    datanode.getDataNodeId(),
                    configManager.getLoadManager().getNodeStatus(datanode.getDataNodeId())));
    this.executor.submitProcedure(
        new RemoveDataNodesProcedure(removeDataNodePlan.getDataNodeLocations(), nodeStatusMap));
    LOGGER.info(
        ManagerMessages.SUBMIT_REMOVEDATANODESPROCEDURE_SUCCESSFULLY,
        removeDataNodePlan.getDataNodeLocations());
    return true;
  }

  public boolean removeAINode(RemoveAINodePlan removeAINodePlan) {
    this.executor.submitProcedure(new RemoveAINodeProcedure(removeAINodePlan.getAINodeLocation()));
    LOGGER.info(
        ManagerMessages.SUBMIT_REMOVEAINODEPROCEDURE_SUCCESSFULLY,
        removeAINodePlan.getAINodeLocation());
    return true;
  }

  public TSStatus checkRemoveDataNodes(List<TDataNodeLocation> dataNodeLocations) {
    // 1. Only one RemoveDataNodesProcedure is allowed in the cluster
    Optional<Procedure<ConfigNodeProcedureEnv>> anotherRemoveProcedure =
        getExecutor().getProcedures().values().stream()
            .filter(
                procedure -> {
                  if (procedure instanceof RemoveDataNodesProcedure) {
                    return !procedure.isFinished();
                  }
                  return false;
                })
            .findAny();

    String failMessage = null;
    if (anotherRemoveProcedure.isPresent()) {
      List<TDataNodeLocation> anotherRemoveDataNodes =
          ((RemoveDataNodesProcedure) anotherRemoveProcedure.get()).getRemovedDataNodes();
      failMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_SUBMIT_REMOVEDATANODESPROCEDURE_FAILED_BECAUSE_ANOTHER_REMOVEDATANODESPROCEDURE_ARG_IS_ALREADY_IN_PROCESSING_IOTDB_IS_ABLE_TO_HAVE_AT_MOST_1_REMOVEDATANODESPROCEDURE_AT_THE_SAME_TIME_FOR_FURTHER_INFORMATION_PLEASE_SEARCH_PID_ARG_IN_LOG_2CF436E9,
              anotherRemoveDataNodes,
              anotherRemoveProcedure.get().getProcId());
    }

    // 2. Check if the RemoveDataNodesProcedure conflicts with the RegionMigrateProcedure
    Set<TConsensusGroupId> removedDataNodesRegionSet =
        getEnv().getRemoveDataNodeHandler().getRemovedDataNodesRegionSet(dataNodeLocations);
    Optional<Procedure<ConfigNodeProcedureEnv>> conflictRegionMigrateProcedure =
        getExecutor().getProcedures().values().stream()
            .filter(
                procedure -> {
                  if (procedure instanceof RegionMigrateProcedure) {
                    RegionMigrateProcedure regionMigrateProcedure =
                        (RegionMigrateProcedure) procedure;
                    if (regionMigrateProcedure.isFinished()) {
                      return false;
                    }
                    return removedDataNodesRegionSet.contains(regionMigrateProcedure.getRegionId())
                        || dataNodeLocations.contains(regionMigrateProcedure.getDestDataNode());
                  }
                  return false;
                })
            .findAny();
    if (conflictRegionMigrateProcedure.isPresent()) {
      failMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_SUBMIT_REMOVEDATANODESPROCEDURE_FAILED_BECAUSE_ANOTHER_REGIONMIGRATEPROCEDURE_ARG_IS_ALREADY_IN_PROCESSING_WHICH_CONFLICTS_WITH_THIS_REMOVEDATANODESPROCEDURE_THE_REGIONMIGRATEPROCEDURE_IS_MIGRATING_THE_REGION_ARG_TO_THE_DATANODE_ARG_FOR_FURTHER_INFORMATION_PLEASE_SEARCH_PID_ARG_IN_LOG_4417FBB5,
              conflictRegionMigrateProcedure.get().getProcId(),
              ((RegionMigrateProcedure) conflictRegionMigrateProcedure.get()).getRegionId(),
              ((RegionMigrateProcedure) conflictRegionMigrateProcedure.get()).getDestDataNode(),
              conflictRegionMigrateProcedure.get().getProcId());
    }
    // 3. Check if the RegionMigrateProcedure generated by RemoveDataNodesProcedure conflicts with
    // each other
    List<RegionMigrationPlan> regionMigrationPlans =
        getEnv().getRemoveDataNodeHandler().getRegionMigrationPlans(dataNodeLocations);
    removedDataNodesRegionSet.clear();
    for (RegionMigrationPlan regionMigrationPlan : regionMigrationPlans) {
      if (removedDataNodesRegionSet.contains(regionMigrationPlan.getRegionId())) {
        failMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_SUBMIT_REMOVEDATANODESPROCEDURE_FAILED_BECAUSE_THE_REGIONMIGRATEPROCEDURE_GENERATED_BY_THIS_REMOVEDATANODESPROCEDURE_CONFLICTS_WITH_EACH_OTHER_ONLY_ONE_REPLICA_OF_THE_SAME_CONSENSUS_GROUP_IS_ALLOWED_TO_BE_MIGRATED_AT_THE_SAME_TIME_THE_CONFLICT_REGION_ID_IS_ARG_7B427300,
                regionMigrationPlan.getRegionId());
        break;
      }
      removedDataNodesRegionSet.add(regionMigrationPlan.getRegionId());
    }

    // 4. Check if there are any other unknown, stopped or readonly DataNodes in the consensus
    // group that are not the remove DataNodes

    for (TDataNodeLocation removeDataNode : dataNodeLocations) {
      Set<TDataNodeLocation> relatedDataNodes =
          getEnv().getRemoveDataNodeHandler().getRelatedDataNodeLocations(removeDataNode);
      relatedDataNodes.remove(removeDataNode);

      for (TDataNodeLocation relatedDataNode : relatedDataNodes) {
        NodeStatus nodeStatus =
            getConfigManager().getLoadManager().getNodeStatus(relatedDataNode.getDataNodeId());
        if (nodeStatus.isOffline() || nodeStatus == NodeStatus.ReadOnly) {
          failMessage =
              String.format(
                  ProcedureMessages
                      .MESSAGE_SUBMIT_REMOVEDATANODESPROCEDURE_FAILED_BECAUSE_WHEN_THERE_ARE_OTHER_UNKNOWN_STOPPED_OR_READONLY_NODES_IN_THE_CONSENSUS_GROUP_THAT_ARE_NOT_REMOVE_NODES_THE_REMOVE_OPERATION_CANNOT_BE_PERFORMED_FOR_SECURITY_REASONS_PLEASE_CHECK_THE_STATUS_OF_THE_NODE_ARG_AND_ENSURE_IT_IS_RUNNING_5063B3F6,
                  relatedDataNode.getDataNodeId());
        }
      }
    }

    if (failMessage != null) {
      LOGGER.warn(failMessage);
      TSStatus failStatus = new TSStatus(TSStatusCode.REMOVE_DATANODE_ERROR.getStatusCode());
      failStatus.setMessage(failMessage);
      return failStatus;
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  /**
   * Collect the ids of all DataNodes that an in-progress {@link RemoveDataNodesProcedure} is
   * removing.
   *
   * <p>A DataNode being removed must not receive any newly allocated Region replica: doing so would
   * leave a replica stranded on a node that is about to disappear, blocking the removal from ever
   * completing. We cannot rely on the node's {@link NodeStatus} here, because a DataNode that was
   * killed (e.g. {@code kill -9}) before removal is reported as {@link NodeStatus#Unknown} by the
   * failure detector rather than {@link NodeStatus#Removing}, so a status filter alone would still
   * let it through. The authoritative source is therefore the running procedure itself, which holds
   * the removing DataNode list and survives leader switches via procedure persistence.
   *
   * @return the set of DataNode ids currently being removed (empty if no removal is in progress)
   */
  public Set<Integer> getRemovingDataNodeIds() {
    return getExecutor().getProcedures().values().stream()
        .filter(procedure -> procedure instanceof RemoveDataNodesProcedure)
        .filter(procedure -> !procedure.isFinished())
        .flatMap(procedure -> ((RemoveDataNodesProcedure) procedure).getRemovedDataNodes().stream())
        .map(TDataNodeLocation::getDataNodeId)
        .collect(Collectors.toSet());
  }

  // region region operation related check

  /**
   * Checks whether region migration is allowed.
   *
   * @param migrateRegionReq the migration request details
   * @param regionGroupId the ID of the consensus group for the region
   * @param originalDataNode the original DataNode location from which the region is being migrated
   * @param destDataNode the destination DataNode location to which the region is being migrated
   * @param coordinatorForAddPeer the DataNode location acting as the coordinator for adding a peer
   * @return the status of the migration request (TSStatus)
   */
  private TSStatus checkMigrateRegion(
      TMigrateRegionReq migrateRegionReq,
      int regionId,
      TConsensusGroupId regionGroupId,
      TDataNodeLocation originalDataNode,
      TDataNodeLocation destDataNode,
      TDataNodeLocation coordinatorForAddPeer) {
    String failMessage;
    if ((failMessage =
            regionOperationCommonCheck(
                regionGroupId,
                destDataNode,
                Arrays.asList(
                    new Pair<>(
                        ManagerMessages.EXCEPTION_ORIGINAL_DATANODE_E1F76128, originalDataNode),
                    new Pair<>(
                        ManagerMessages.EXCEPTION_DESTINATION_DATANODE_ABA20AFE, destDataNode),
                    new Pair<>(
                        ManagerMessages.EXCEPTION_COORDINATOR_FOR_ADD_PEER_92999E70,
                        coordinatorForAddPeer)),
                migrateRegionReq.getModel(),
                NodeStatus.Running))
        != null) {
      // do nothing
    } else if (configManager
        .getPartitionManager()
        .getAllReplicaSets(originalDataNode.getDataNodeId())
        .stream()
        .noneMatch(replicaSet -> replicaSet.getRegionId().equals(regionGroupId))) {
      failMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_SUBMIT_REGIONMIGRATEPROCEDURE_FAILED_BECAUSE_THE_ORIGINAL_DATANODE_ARG_DOESN_T_CONTAIN_REGION_ARG_E0013C8F,
              migrateRegionReq.getFromId(),
              regionId);
    } else if (configManager
        .getPartitionManager()
        .getAllReplicaSets(destDataNode.getDataNodeId())
        .stream()
        .anyMatch(replicaSet -> replicaSet.getRegionId().equals(regionGroupId))) {
      failMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_SUBMIT_REGIONMIGRATEPROCEDURE_FAILED_BECAUSE_THE_TARGET_DATANODE_ARG_ALREADY_CONTAINS_REGION_ARG_9BC561F5,
              migrateRegionReq.getToId(),
              regionId);
    }

    if (failMessage != null) {
      LOGGER.warn(failMessage);
      TSStatus failStatus = new TSStatus(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
      failStatus.setMessage(failMessage);
      return failStatus;
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  private TSStatus checkReconstructRegion(
      TReconstructRegionReq req,
      TConsensusGroupId regionId,
      TDataNodeLocation targetDataNode,
      TDataNodeLocation coordinator) {
    String failMessage =
        regionOperationCommonCheck(
            regionId,
            targetDataNode,
            Arrays.asList(
                new Pair<>(ManagerMessages.EXCEPTION_TARGET_DATANODE_78D8241E, targetDataNode),
                new Pair<>("Coordinator", coordinator)),
            req.getModel(),
            NodeStatus.Running);

    if (configManager
            .getPartitionManager()
            .getAllReplicaSetsMap(regionId.getType())
            .get(regionId)
            .getDataNodeLocationsSize()
        == 1) {
      failMessage =
          String.format(
              ManagerMessages.EXCEPTION_ARG_ONLY_HAS_1_REPLICA_IT_CANNOT_BE_RECONSTRUCTED_988920D7,
              regionId);
    } else if (configManager
        .getPartitionManager()
        .getAllReplicaSets(targetDataNode.getDataNodeId())
        .stream()
        .noneMatch(replicaSet -> replicaSet.getRegionId().equals(regionId))) {
      failMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_SUBMIT_RECONSTRUCTREGIONPROCEDURE_FAILED_BECAUSE_THE_TARGET_DATANODE_ARG_DOESN_T_CONTAIN_REGION_ARG_FE53A85F,
              req.getDataNodeId(),
              regionId);
    }

    if (failMessage != null) {
      LOGGER.warn(failMessage);
      TSStatus failStatus = new TSStatus(TSStatusCode.RECONSTRUCT_REGION_ERROR.getStatusCode());
      failStatus.setMessage(failMessage);
      return failStatus;
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  private TSStatus checkExtendRegion(
      TExtendRegionReq req,
      TConsensusGroupId regionId,
      TDataNodeLocation targetDataNode,
      TDataNodeLocation coordinator) {
    String failMessage =
        regionOperationCommonCheck(
            regionId,
            targetDataNode,
            Arrays.asList(
                new Pair<>(ManagerMessages.EXCEPTION_TARGET_DATANODE_78D8241E, targetDataNode),
                new Pair<>("Coordinator", coordinator)),
            req.getModel(),
            NodeStatus.Running);
    if (configManager
        .getPartitionManager()
        .getAllReplicaSets(targetDataNode.getDataNodeId())
        .stream()
        .anyMatch(replicaSet -> replicaSet.getRegionId().equals(regionId))) {
      failMessage =
          String.format(
              ManagerMessages.EXCEPTION_TARGET_DATANODE_ARG_ALREADY_CONTAINS_REGION_ARG_04CEE3BB,
              targetDataNode.getDataNodeId(),
              regionId);
    }

    if (failMessage != null) {
      LOGGER.warn(failMessage);
      TSStatus failStatus = new TSStatus(TSStatusCode.EXTEND_REGION_ERROR.getStatusCode());
      failStatus.setMessage(failMessage);
      return failStatus;
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  private TSStatus checkRemoveRegion(
      TRemoveRegionReq req,
      TConsensusGroupId regionId,
      TDataNodeLocation targetDataNode,
      TDataNodeLocation coordinator) {
    String failMessage =
        regionOperationCommonCheck(
            regionId,
            targetDataNode,
            Arrays.asList(new Pair<>("Coordinator", coordinator)),
            req.getModel(),
            NodeStatus.Running,
            NodeStatus.ReadOnly);

    if (configManager
            .getPartitionManager()
            .getAllReplicaSetsMap(regionId.getType())
            .get(regionId)
            .getDataNodeLocationsSize()
        == 1) {
      failMessage =
          String.format(
              ManagerMessages.EXCEPTION_ARG_ONLY_HAS_1_REPLICA_IT_CANNOT_BE_REMOVED_8B9BBE04,
              regionId);
    } else if (configManager
        .getPartitionManager()
        .getAllReplicaSets(targetDataNode.getDataNodeId())
        .stream()
        .noneMatch(replicaSet -> replicaSet.getRegionId().equals(regionId))) {
      failMessage =
          String.format(
              ManagerMessages.EXCEPTION_TARGET_DATANODE_ARG_DOESN_T_CONTAIN_REGION_ARG_ABAF6E86,
              req.getDataNodeId(),
              regionId);
    }

    if (failMessage != null) {
      LOGGER.warn(failMessage);
      TSStatus failStatus = new TSStatus(TSStatusCode.REMOVE_REGION_PEER_ERROR.getStatusCode());
      failStatus.setMessage(failMessage);
      return failStatus;
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  /**
   * The common checks of all region operations, include migration, reconstruction, extension,
   * removing
   *
   * @param regionId region group id, also called consensus group id
   * @param targetDataNode DataNode participating in the region operation
   * @param relatedDataNodes Pair<Identity, Node Location>
   * @param targetDataNodeAllowedStatuses statuses accepted for the target DataNode
   * @return The reason if check failed, or null if check pass
   */
  private String regionOperationCommonCheck(
      TConsensusGroupId regionId,
      TDataNodeLocation targetDataNode,
      List<Pair<String, TDataNodeLocation>> relatedDataNodes,
      Model model,
      NodeStatus... targetDataNodeAllowedStatuses) {
    String failMessage;
    ConfigNodeConfig conf = ConfigNodeDescriptor.getInstance().getConf();

    if (TConsensusGroupType.DataRegion == regionId.getType()
        && ConsensusFactory.SIMPLE_CONSENSUS.equals(conf.getDataRegionConsensusProtocolClass())) {
      failMessage =
          ManagerMessages.EXCEPTION_SIMPLECONSENSUS_NOT_SUPPORTS_REGION_OPERATION_9E4F9731;
    } else if (TConsensusGroupType.SchemaRegion == regionId.getType()
        && ConsensusFactory.SIMPLE_CONSENSUS.equals(conf.getSchemaRegionConsensusProtocolClass())) {
      failMessage =
          ManagerMessages.EXCEPTION_SIMPLECONSENSUS_NOT_SUPPORTS_REGION_OPERATION_9E4F9731;
    } else if ((failMessage = checkRegionOperationDuplication(regionId)) != null) {
      // need to do nothing more
    } else if (relatedDataNodes.stream().anyMatch(pair -> pair.getRight() == null)) {
      Pair<String, TDataNodeLocation> nullPair =
          relatedDataNodes.stream().filter(pair -> pair.getRight() == null).findAny().get();
      failMessage =
          String.format(ManagerMessages.EXCEPTION_CANNOT_FIND_ARG_D2C34365, nullPair.getLeft());
    } else if (targetDataNode != null
        && !configManager
            .getNodeManager()
            .filterDataNodeThroughStatus(targetDataNodeAllowedStatuses)
            .stream()
            .map(TDataNodeConfiguration::getLocation)
            .map(TDataNodeLocation::getDataNodeId)
            .collect(Collectors.toSet())
            .contains(targetDataNode.getDataNodeId())) {
      // The accepted statuses depend on the region operation. For example, REMOVE REGION also
      // accepts a ReadOnly target because the target replica is being removed.
      failMessage =
          String.format(
              ManagerMessages.EXCEPTION_TARGET_DATANODE_ARG_IS_NOT_IN_RUNNING_STATUS_2A2180BA,
              targetDataNode.getDataNodeId());
    } else if ((failMessage = checkRegionOperationWithRemoveDataNode(regionId, targetDataNode))
        != null) {
      // need to do nothing more
    } else if ((failMessage = checkRegionOperationModelCorrectness(regionId, model)) != null) {
      // need to do nothing more
    }

    return failMessage;
  }

  private String checkRegionOperationWithRemoveDataNode(
      TConsensusGroupId regionId, TDataNodeLocation targetDataNode) {
    Optional<Procedure<ConfigNodeProcedureEnv>> conflictRemoveDataNodesProcedure =
        getExecutor().getProcedures().values().stream()
            .filter(
                procedure -> {
                  if (procedure instanceof RemoveDataNodesProcedure) {
                    return !procedure.isFinished();
                  }
                  return false;
                })
            .findAny();

    if (conflictRemoveDataNodesProcedure.isPresent()) {
      RemoveDataNodeHandler removeDataNodeHandler = env.getRemoveDataNodeHandler();
      List<TDataNodeLocation> removedDataNodes =
          ((RemoveDataNodesProcedure) conflictRemoveDataNodesProcedure.get()).getRemovedDataNodes();
      Set<TConsensusGroupId> removedDataNodesRegionSet =
          removeDataNodeHandler.getRemovedDataNodesRegionSet(removedDataNodes);
      if (removedDataNodesRegionSet.contains(regionId)) {
        return String.format(
            ManagerMessages
                .EXCEPTION_ANOTHER_REMOVEDATANODESPROCEDURE_ARG_IS_ALREADY_IN_PROCESSING_WHICH_CONFLICTS_WITH_THIS_PROCEDURE_THE_REMOVEDATANODESPROCEDURE_IS_REMOVING_THE_DATANODES_ARG_WHICH_CONTAINS_THE_REGION_ARG_FOR_FURTHER_INFORMATION_PLEASE_SEARCH_PID_ARG_IN_LOG_7FAF09DA,
            conflictRemoveDataNodesProcedure.get().getProcId(),
            removedDataNodes,
            regionId,
            conflictRemoveDataNodesProcedure.get().getProcId());
      } else if (removedDataNodes.contains(targetDataNode)) {
        return String.format(
            ManagerMessages
                .EXCEPTION_ANOTHER_REMOVEDATANODESPROCEDURE_ARG_IS_ALREADY_IN_PROCESSING_WHICH_CONFLICTS_WITH_THIS_PROCEDURE_THE_REMOVEDATANODESPROCEDURE_IS_REMOVING_THE_TARGET_DATANODE_ARG_FOR_FURTHER_INFORMATION_PLEASE_SEARCH_PID_ARG_IN_LOG_06E88C1C,
            conflictRemoveDataNodesProcedure.get().getProcId(),
            targetDataNode,
            conflictRemoveDataNodesProcedure.get().getProcId());
      }
    }
    return null;
  }

  private String checkRegionOperationDuplication(TConsensusGroupId regionId) {
    List<? extends RegionOperationProcedure<?>> otherRegionMemberChangeProcedures =
        getRegionOperationProcedures()
            .filter(
                regionMemberChangeProcedure ->
                    regionId.equals(regionMemberChangeProcedure.getRegionId()))
            .collect(Collectors.toList());
    if (!otherRegionMemberChangeProcedures.isEmpty()) {
      return String.format(
          ManagerMessages
              .EXCEPTION_ARG_HAS_SOME_OTHER_REGION_OPERATION_PROCEDURES_IN_PROGRESS_THEIR_PROCEDURE_ID_IS_ARG_F64BEEC1,
          regionId,
          otherRegionMemberChangeProcedures);
    }
    return null;
  }

  public List<TConsensusGroupId> getRegionOperationConsensusIds() {
    return getRegionOperationProcedures()
        .map(RegionOperationProcedure::getRegionId)
        .distinct()
        .collect(Collectors.toList());
  }

  private Stream<RegionOperationProcedure<?>> getRegionOperationProcedures() {
    return getExecutor().getProcedures().values().stream()
        .filter(procedure -> !procedure.isFinished())
        .filter(procedure -> procedure instanceof RegionOperationProcedure)
        .map(procedure -> (RegionOperationProcedure<?>) procedure);
  }

  private String checkRegionOperationModelCorrectness(TConsensusGroupId regionId, Model model) {
    String databaseName = configManager.getPartitionManager().getRegionDatabase(regionId);
    boolean isTreeModelDatabase = databaseName.startsWith(SqlConstant.TREE_MODEL_DATABASE_PREFIX);
    if (Model.TREE == model && isTreeModelDatabase
        || Model.TABLE == model && !isTreeModelDatabase) {
      return null;
    }
    return String.format(
        ManagerMessages
            .EXCEPTION_THE_REGION_S_DATABASE_ARG_IS_BELONG_TO_ARG_MODEL_BUT_THE_MODEL_YOU_ARE_OPERATING_IS_ARG_2A0C563A,
        databaseName,
        isTreeModelDatabase ? Model.TREE.toString() : Model.TABLE.toString(),
        model.toString());
  }

  // end region

  public TSStatus migrateRegion(TMigrateRegionReq req) {
    try (AutoCloseableLock ignoredLock =
        AutoCloseableLock.acquire(env.getSubmitRegionMigrateLock())) {
      final TDataNodeLocation originalDataNode =
          getRegisteredDataNodeLocationOrNull(req.getFromId());
      final TDataNodeLocation destDataNode = getRegisteredDataNodeLocationOrNull(req.getToId());
      if (originalDataNode == null) {
        return new TSStatus(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_SOURCE_DATANODE_ARG_DOES_NOT_EXIST_IN_THE_CLUSTER_2255633C,
                    req.getFromId()));
      }
      if (destDataNode == null) {
        return new TSStatus(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_TARGET_DATANODE_ARG_DOES_NOT_EXIST_IN_THE_CLUSTER_679D59AF,
                    req.getToId()));
      }
      if (req.getFromId() == req.getToId()) {
        return new TSStatus(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_SOURCE_AND_TARGET_DATANODE_IDS_MUST_BE_DIFFERENT_ARG_286D3838,
                    req.getFromId()));
      }

      List<TConsensusGroupId> regionIds = new ArrayList<>();
      TSStatus status =
          checkRegionIds(req.getRegionIds(), regionIds, TSStatusCode.MIGRATE_REGION_ERROR);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      final RegionMaintainHandler handler = env.getRegionMaintainHandler();
      List<RegionMigrateProcedure> procedures = new ArrayList<>();
      for (TConsensusGroupId regionId : regionIds) {
        final TDataNodeLocation coordinator =
            handler
                .filterDataNodeWithOtherRegionReplica(
                    regionId,
                    destDataNode,
                    NodeStatus.Running,
                    NodeStatus.Removing,
                    NodeStatus.ReadOnly)
                .orElse(null);
        status =
            checkMigrateRegion(
                req, regionId.getId(), regionId, originalDataNode, destDataNode, coordinator);
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
        procedures.add(
            new RegionMigrateProcedure(
                regionId, originalDataNode, destDataNode, coordinator, destDataNode));
      }
      return submitRegionOperationProcedures(procedures);
    }
  }

  /**
   * Resolve the location of a registered DataNode, or return {@code null} if the given id does not
   * belong to any registered DataNode (e.g. it is a ConfigNode id or simply does not exist). {@link
   * org.apache.iotdb.confignode.manager.node.NodeManager#getRegisteredDataNode} returns an empty
   * {@link TDataNodeConfiguration} whose location is {@code null} in that case, so callers must not
   * dereference the result blindly.
   */
  private TDataNodeLocation getRegisteredDataNodeLocationOrNull(int dataNodeId) {
    final TDataNodeConfiguration dataNodeConfiguration =
        configManager.getNodeManager().getRegisteredDataNode(dataNodeId);
    return dataNodeConfiguration == null ? null : dataNodeConfiguration.getLocation();
  }

  public TSStatus reconstructRegion(TReconstructRegionReq req) {
    try (AutoCloseableLock ignoredLock =
        AutoCloseableLock.acquire(env.getSubmitRegionMigrateLock())) {
      final TDataNodeLocation targetDataNode =
          getRegisteredDataNodeLocationOrNull(req.getDataNodeId());
      if (targetDataNode == null) {
        return new TSStatus(TSStatusCode.RECONSTRUCT_REGION_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_TARGET_DATANODE_ARG_DOES_NOT_EXIST_IN_THE_CLUSTER_679D59AF,
                    req.getDataNodeId()));
      }

      List<TConsensusGroupId> regionIds = new ArrayList<>();
      TSStatus status =
          checkRegionIds(req.getRegionIds(), regionIds, TSStatusCode.RECONSTRUCT_REGION_ERROR);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      final RegionMaintainHandler handler = env.getRegionMaintainHandler();
      List<ReconstructRegionProcedure> procedures = new ArrayList<>();
      for (TConsensusGroupId regionId : regionIds) {
        final TDataNodeLocation coordinator =
            handler
                .filterDataNodeWithOtherRegionReplica(
                    regionId,
                    targetDataNode,
                    NodeStatus.Running,
                    NodeStatus.Removing,
                    NodeStatus.ReadOnly)
                .orElse(null);
        status = checkReconstructRegion(req, regionId, targetDataNode, coordinator);
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
        procedures.add(new ReconstructRegionProcedure(regionId, targetDataNode, coordinator));
      }
      return submitRegionOperationProcedures(procedures);
    }
  }

  public TSStatus extendRegions(TExtendRegionReq req) {
    try (AutoCloseableLock ignoredLock =
        AutoCloseableLock.acquire(env.getSubmitRegionMigrateLock())) {
      final TDataNodeLocation targetDataNode =
          getRegisteredDataNodeLocationOrNull(req.getDataNodeId());
      if (targetDataNode == null) {
        return new TSStatus(TSStatusCode.EXTEND_REGION_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_TARGET_DATANODE_ARG_DOES_NOT_EXIST_IN_THE_CLUSTER_679D59AF,
                    req.getDataNodeId()));
      }

      List<TConsensusGroupId> regionIds = new ArrayList<>();
      TSStatus status =
          checkRegionIds(req.getRegionId(), regionIds, TSStatusCode.EXTEND_REGION_ERROR);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      final RegionMaintainHandler handler = env.getRegionMaintainHandler();
      List<AddRegionPeerProcedure> procedures = new ArrayList<>();
      for (TConsensusGroupId regionId : regionIds) {
        final TDataNodeLocation coordinator =
            handler
                .filterDataNodeWithOtherRegionReplica(
                    regionId,
                    targetDataNode,
                    NodeStatus.Running,
                    NodeStatus.Removing,
                    NodeStatus.ReadOnly)
                .orElse(null);
        status = checkExtendRegion(req, regionId, targetDataNode, coordinator);
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
        procedures.add(new AddRegionPeerProcedure(regionId, coordinator, targetDataNode));
      }
      return submitRegionOperationProcedures(procedures);
    }
  }

  public TSStatus removeRegions(TRemoveRegionReq req) {
    try (AutoCloseableLock ignoredLock =
        AutoCloseableLock.acquire(env.getSubmitRegionMigrateLock())) {
      final TDataNodeLocation targetDataNode =
          getRegisteredDataNodeLocationOrNull(req.getDataNodeId());
      if (targetDataNode == null) {
        return new TSStatus(TSStatusCode.REMOVE_REGION_PEER_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_TARGET_DATANODE_ARG_DOES_NOT_EXIST_IN_THE_CLUSTER_679D59AF,
                    req.getDataNodeId()));
      }

      List<TConsensusGroupId> regionIds = new ArrayList<>();
      TSStatus status =
          checkRegionIds(req.getRegionId(), regionIds, TSStatusCode.REMOVE_REGION_PEER_ERROR);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      final RegionMaintainHandler handler = env.getRegionMaintainHandler();
      List<RemoveRegionPeerProcedure> procedures = new ArrayList<>();
      for (TConsensusGroupId regionId : regionIds) {
        final TDataNodeLocation coordinator =
            handler
                .filterDataNodeWithOtherRegionReplica(
                    regionId,
                    targetDataNode,
                    NodeStatus.Running,
                    NodeStatus.Removing,
                    NodeStatus.ReadOnly)
                .orElse(null);
        status = checkRemoveRegion(req, regionId, targetDataNode, coordinator);
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
        procedures.add(new RemoveRegionPeerProcedure(regionId, coordinator, targetDataNode));
      }
      return submitRegionOperationProcedures(procedures);
    }
  }

  /** Resolve every region ID before preparing or submitting any region operation. */
  private TSStatus checkRegionIds(
      List<Integer> requestedRegionIds, List<TConsensusGroupId> regionIds, TSStatusCode errorCode) {
    if (requestedRegionIds == null || requestedRegionIds.isEmpty()) {
      return new TSStatus(errorCode.getStatusCode())
          .setMessage(ManagerMessages.MESSAGE_REGION_IDS_MUST_NOT_BE_EMPTY_B42DAAFD);
    }
    Set<Integer> seenRegionIds = new HashSet<>();
    for (int regionId : requestedRegionIds) {
      if (!seenRegionIds.add(regionId)) {
        return new TSStatus(errorCode.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages.MESSAGE_DUPLICATE_REGION_ID_ARG_IN_THE_REQUEST_B6FFCCFC,
                    regionId));
      }
      Optional<TConsensusGroupId> resolvedRegionId =
          configManager.getPartitionManager().findTConsensusGroupIdByRegionId(regionId);
      if (!resolvedRegionId.isPresent()) {
        return new TSStatus(errorCode.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages.MESSAGE_REGION_ARG_DOES_NOT_EXIST_3C8400C9, regionId));
      }
      regionIds.add(resolvedRegionId.get());
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  /**
   * Called with the submission lock held, only after every region has passed validation. This
   * prevents validation failures from leaving a partially submitted request.
   */
  private TSStatus submitRegionOperationProcedures(
      List<? extends RegionOperationProcedure<?>> procedures) {
    for (RegionOperationProcedure<?> procedure : procedures) {
      executor.submitProcedure(procedure);
      LOGGER.info(
          ManagerMessages.LOG_SUBMIT_REGION_OPERATION_PROCEDURE_SUCCESSFULLY_ARG_90468B38,
          procedure);
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  // endregion

  /**
   * Generate {@link CreateRegionGroupsProcedure} and wait until it finished.
   *
   * @return {@link TSStatusCode#SUCCESS_STATUS} if all RegionGroups have been created successfully,
   *     {@link TSStatusCode#CREATE_REGION_ERROR} otherwise
   */
  public TSStatus createRegionGroups(
      final TConsensusGroupType consensusGroupType,
      final CreateRegionGroupsPlan createRegionGroupsPlan) {
    final CreateRegionGroupsProcedure procedure =
        new CreateRegionGroupsProcedure(consensusGroupType, createRegionGroupsPlan);
    executor.submitProcedure(procedure);
    final TSStatus status = waitingProcedureFinished(procedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      return new TSStatus(TSStatusCode.CREATE_REGION_ERROR.getStatusCode())
          .setMessage(status.getMessage());
    }
  }

  /**
   * Generate {@link CreateTriggerProcedure} and wait until it finished.
   *
   * @return {@link TSStatusCode#SUCCESS_STATUS} if the trigger has been created successfully,
   *     {@link TSStatusCode#CREATE_TRIGGER_ERROR} otherwise
   */
  public TSStatus createTrigger(
      TriggerInformation triggerInformation, Binary jarFile, boolean isGeneratedByPipe) {
    final CreateTriggerProcedure createTriggerProcedure =
        new CreateTriggerProcedure(triggerInformation, jarFile, isGeneratedByPipe);
    try {
      if (jarFile != null
          && new UpdateProcedurePlan(createTriggerProcedure).getSerializedSize() > planSizeLimit) {
        return new TSStatus(TSStatusCode.CREATE_TRIGGER_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_FAIL_CREATE_TRIGGER_ARG_SIZE_JAR_TOO_LARGE_YOU_CAN_11869523,
                    triggerInformation.getTriggerName()));
      }
    } catch (IOException e) {
      return new TSStatus(TSStatusCode.CREATE_TRIGGER_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }

    executor.submitProcedure(createTriggerProcedure);
    TSStatus status = waitingProcedureFinished(createTriggerProcedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      return new TSStatus(TSStatusCode.CREATE_TRIGGER_ERROR.getStatusCode())
          .setMessage(status.getMessage());
    }
  }

  /**
   * Generate {@link DropTriggerProcedure} and wait until it finished.
   *
   * @return {@link TSStatusCode#SUCCESS_STATUS} if the trigger has been dropped successfully,
   *     {@link TSStatusCode#DROP_TRIGGER_ERROR} otherwise
   */
  public TSStatus dropTrigger(
      String triggerName, boolean isGeneratedByPipe, boolean isSetIfExistsCondition) {
    DropTriggerProcedure procedure =
        new DropTriggerProcedure(triggerName, isGeneratedByPipe, isSetIfExistsCondition);
    executor.submitProcedure(procedure);
    TSStatus status = waitingProcedureFinished(procedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      return new TSStatus(TSStatusCode.DROP_TRIGGER_ERROR.getStatusCode())
          .setMessage(status.getMessage());
    }
  }

  public TSStatus createCQ(TCreateCQReq req, ScheduledExecutorService scheduledExecutor) {
    CreateCQProcedure procedure = new CreateCQProcedure(req, scheduledExecutor);
    executor.submitProcedure(procedure);
    return waitingProcedureFinished(procedure);
  }

  public TSStatus createPipePlugin(
      PipePluginMeta pipePluginMeta, byte[] jarFile, boolean isSetIfNotExistsCondition) {
    final CreatePipePluginProcedure createPipePluginProcedure =
        new CreatePipePluginProcedure(pipePluginMeta, jarFile, isSetIfNotExistsCondition);
    try {
      if (jarFile != null
          && new UpdateProcedurePlan(createPipePluginProcedure).getSerializedSize()
              > planSizeLimit) {
        return new TSStatus(TSStatusCode.CREATE_PIPE_PLUGIN_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages
                        .MESSAGE_FAIL_CREATE_PIPE_PLUGIN_ARG_SIZE_JAR_TOO_LARGE_YOU_D194A893,
                    pipePluginMeta.getPluginName()));
      }
    } catch (IOException e) {
      return new TSStatus(TSStatusCode.CREATE_PIPE_PLUGIN_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }

    executor.submitProcedure(createPipePluginProcedure);
    TSStatus status = waitingProcedureFinished(createPipePluginProcedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      return new TSStatus(TSStatusCode.CREATE_PIPE_PLUGIN_ERROR.getStatusCode())
          .setMessage(status.getMessage());
    }
  }

  public TSStatus dropPipePlugin(TDropPipePluginReq req) {
    DropPipePluginProcedure procedure =
        new DropPipePluginProcedure(
            req.getPluginName(), req.isSetIfExistsCondition() && req.isIfExistsCondition());
    executor.submitProcedure(procedure);
    TSStatus status = waitingProcedureFinished(procedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      return new TSStatus(TSStatusCode.DROP_PIPE_PLUGIN_ERROR.getStatusCode())
          .setMessage(status.getMessage());
    }
  }

  public TSStatus createConsensusPipe(TCreatePipeReq req) {
    try {
      CreatePipeProcedureV2 procedure = new CreatePipeProcedureV2(req);
      executor.submitProcedure(procedure);
      return handleConsensusPipeProcedure(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  /**
   * Submit a consensus pipe creation procedure without blocking. The procedure will execute in the
   * background. Failures are logged and can be repaired by the consensus pipe guardian.
   */
  public void createConsensusPipeAsync(TCreatePipeReq req) {
    try {
      CreatePipeProcedureV2 procedure = new CreatePipeProcedureV2(req);
      executor.submitProcedure(procedure);
      LOGGER.info(ManagerMessages.SUBMITTED_ASYNC_CONSENSUS_PIPE_CREATION, req.getPipeName());
    } catch (Exception e) {
      LOGGER.warn(
          ManagerMessages.FAILED_TO_SUBMIT_ASYNC_CONSENSUS_PIPE_CREATION_FOR,
          req.getPipeName(),
          e.getMessage());
    }
  }

  public TSStatus createPipe(TCreatePipeReq req) {
    try {
      final CreatePipeProcedureV2 procedure = new CreatePipeProcedureV2(req);
      return submitPipeOperationAndWait(procedure);
    } catch (final Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus createPipe(TCreatePipeReq req, long deadline) {
    return createPipeWithSubmissionResult(req, deadline).status();
  }

  public PipeOperationSubmissionResult createPipeWithSubmissionResult(
      TCreatePipeReq req, long deadline) {
    try {
      final CreatePipeProcedureV2 procedure = new CreatePipeProcedureV2(req);
      return submitPipeOperationAndWaitWithSubmissionResult(procedure, deadline);
    } catch (final Exception e) {
      return new PipeOperationSubmissionResult(
          new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage()), false);
    }
  }

  public TSStatus alterPipe(final TAlterPipeReq req) {
    try {
      final AlterPipeProcedureV2 procedure = new AlterPipeProcedureV2(req);
      return submitPipeOperationAndWait(procedure);
    } catch (final Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus startConsensusPipe(String pipeName) {
    try {
      StartPipeProcedureV2 procedure =
          new StartPipeProcedureV2(pipeName, resolveIsTableModel(pipeName));
      executor.submitProcedure(procedure);
      return handleConsensusPipeProcedure(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus startPipe(String pipeName) {
    return startPipe(pipeName, false);
  }

  public TSStatus startPipe(String pipeName, boolean isTableModel) {
    try {
      final StartPipeProcedureV2 procedure = new StartPipeProcedureV2(pipeName, isTableModel);
      return submitPipeOperationAndWait(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus stopConsensusPipe(String pipeName) {
    try {
      StopPipeProcedureV2 procedure =
          new StopPipeProcedureV2(pipeName, resolveIsTableModel(pipeName));
      executor.submitProcedure(procedure);
      return handleConsensusPipeProcedure(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus stopPipe(String pipeName) {
    return stopPipe(pipeName, false);
  }

  public TSStatus stopPipe(String pipeName, boolean isTableModel) {
    try {
      final StopPipeProcedureV2 procedure = new StopPipeProcedureV2(pipeName, isTableModel);
      return submitPipeOperationAndWait(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus dropConsensusPipe(String pipeName) {
    try {
      DropPipeProcedureV2 procedure =
          new DropPipeProcedureV2(pipeName, resolveIsTableModel(pipeName));
      executor.submitProcedure(procedure);
      return handleConsensusPipeProcedure(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  /**
   * Submit a consensus pipe drop procedure without blocking. The procedure will execute in the
   * background. Failures are logged and can be repaired by the consensus pipe guardian.
   */
  public void dropConsensusPipeAsync(String pipeName) {
    try {
      DropPipeProcedureV2 procedure =
          new DropPipeProcedureV2(pipeName, resolveIsTableModel(pipeName));
      executor.submitProcedure(procedure);
      LOGGER.info(ManagerMessages.SUBMITTED_ASYNC_CONSENSUS_PIPE_DROP, pipeName);
    } catch (Exception e) {
      LOGGER.warn(
          ManagerMessages.FAILED_TO_SUBMIT_ASYNC_CONSENSUS_PIPE_DROP_FOR, pipeName, e.getMessage());
    }
  }

  public TSStatus dropPipe(String pipeName) {
    return dropPipe(pipeName, false);
  }

  public TSStatus dropPipe(String pipeName, boolean isTableModel) {
    return dropPipe(pipeName, isTableModel, newPipeOperationDeadline());
  }

  public TSStatus dropPipe(String pipeName, boolean isTableModel, long deadline) {
    try {
      final DropPipeProcedureV2 procedure = new DropPipeProcedureV2(pipeName, isTableModel);
      return submitPipeOperationAndWait(procedure, deadline);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  /** Submit a Pipe cleanup drop without blocking, behind the other client Pipe operations. */
  public TSStatus dropPipeAsync(String pipeName, boolean isTableModel) {
    try {
      final DropPipeProcedureV2 procedure = new DropPipeProcedureV2(pipeName, isTableModel);
      procedure.markAsClientOperation();
      executor.submitProcedureAndPersist(procedure);
      LOGGER.info(
          ManagerMessages.LOG_SUBMITTED_ASYNCHRONOUS_PIPE_CLEANUP_DROP_FOR_ARG_35D70950, pipeName);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (Exception e) {
      LOGGER.warn(
          ManagerMessages.LOG_FAILED_TO_SUBMIT_ASYNCHRONOUS_PIPE_CLEANUP_DROP_FOR_ARG_ARG_E5BDCC5B,
          pipeName,
          e.getMessage(),
          e);
      return RpcUtils.getStatus(TSStatusCode.PIPE_ERROR, e.getMessage());
    }
  }

  public static long newPipeOperationDeadline() {
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(PIPE_PROCEDURE_WAIT_TIME_OUT);
  }

  private TSStatus submitPipeOperationAndWait(final AbstractOperatePipeProcedureV2 procedure)
      throws InterruptedException {
    return submitPipeOperationAndWait(procedure, newPipeOperationDeadline());
  }

  private TSStatus submitPipeOperationAndWait(
      final AbstractOperatePipeProcedureV2 procedure, final long deadline)
      throws InterruptedException {
    return submitPipeOperationAndWaitWithSubmissionResult(procedure, deadline).status();
  }

  PipeOperationSubmissionResult submitPipeOperationAndWaitWithSubmissionResult(
      final AbstractOperatePipeProcedureV2 procedure, final long deadline)
      throws InterruptedException {
    boolean submitted = false;
    final long remainingUntilDeadline = deadline - System.nanoTime();
    if (remainingUntilDeadline <= 0
        || !pipeSubmissionLock.tryLock(remainingUntilDeadline, TimeUnit.NANOSECONDS)) {
      return new PipeOperationSubmissionResult(
          RpcUtils.getStatus(
              TSStatusCode.INTERNAL_REQUEST_TIME_OUT,
              String.format(
                  ManagerMessages
                      .MESSAGE_THE_PIPE_OPERATION_ARG_FOR_PIPE_ARG_TIMED_OUT_BEFORE_SUBMISSION_AND_WAS_NOT_SUBMITTED_RETRY_THE_OPERATION_467B8559,
                  procedure.getOperationName(),
                  procedure.getPipeName()),
              ByteBuffer.wrap(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED})),
          false);
    }
    try {
      if (!executor.isRunning()) {
        return new PipeOperationSubmissionResult(
            RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP), false);
      }
      final int waitingTaskCount = executor.getPipeOperationScheduler().getWaitingTaskCount();
      if (waitingTaskCount >= CONFIG_NODE_CONFIG.getPipeOperationQueueCapacity()) {
        return new PipeOperationSubmissionResult(
            RpcUtils.getStatus(
                TSStatusCode.WRITE_PROCESS_REJECT,
                String.format(
                    ManagerMessages
                        .MESSAGE_THE_ASYNCHRONOUS_PIPE_OPERATION_QUEUE_IS_FULL_ARG_WAITING_PROCEDURES_RETRY_LATER_BAB7D2CD,
                    waitingTaskCount)),
            false);
      }
      procedure.markAsClientOperation();
      try {
        executor.submitProcedureAndPersist(procedure);
        submitted = true;
      } catch (final Exception e) {
        return new PipeOperationSubmissionResult(
            RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage()), false);
      }
    } finally {
      pipeSubmissionLock.unlock();
    }

    long remaining;
    while (executor.isRunning()
        && !executor.isCompleted(procedure.getProcId())
        && (remaining = deadline - System.nanoTime()) > 0) {
      TimeUnit.NANOSECONDS.sleep(
          Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(PROCEDURE_WAIT_RETRY_TIMEOUT)));
    }

    final boolean completed = executor.isCompleted(procedure.getProcId());
    if (completed && procedure.isFailed()) {
      return new PipeOperationSubmissionResult(
          new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode())
              .setMessage(procedure.getException().getMessage()),
          true);
    }
    if (completed && procedure.isSuccess()) {
      return new PipeOperationSubmissionResult(
          procedure.getResult() == null
              ? StatusUtils.OK
              : RpcUtils.getStatus(
                  TSStatusCode.SUCCESS_STATUS,
                  new String(procedure.getResult(), StandardCharsets.UTF_8)),
          true);
    }
    if (!procedure.isFailed() && procedure.isPipeMetaPersisted()) {
      return new PipeOperationSubmissionResult(
          RpcUtils.getStatus(
              TSStatusCode.SUCCESS_STATUS,
              String.format(
                  ManagerMessages
                      .MESSAGE_PIPE_OPERATION_ARG_FOR_PIPE_ARG_HAS_BEEN_PERSISTED_BY_CONFIGNODE_DATANODES_ARE_APPLYING_IT_QUERY_SHOW_PIPE_PROCEDURES_TREE_MODEL_OR_INFORMATION_SCHEMA_PIPE_PROCEDURES_TABLE_MODEL_FOR_PROGRESS_PROCEDUREID_ARG_2BC116B9,
                  procedure.getOperationName(),
                  procedure.getPipeName(),
                  procedure.getProcId())),
          true);
    }

    return new PipeOperationSubmissionResult(
        RpcUtils.getStatus(
            TSStatusCode.INTERNAL_REQUEST_TIME_OUT,
            executor.getPipeOperationScheduler().isQueued(procedure.getProcId())
                ? String.format(
                    ManagerMessages
                        .MESSAGE_PIPE_OPERATION_ARG_TIMED_OUT_PROCEDUREID_ARG_IT_IS_WAITING_IN_THE_PIPE_OPERATION_QUEUE_QUERY_SHOW_PIPE_PROCEDURES_TREE_MODEL_OR_INFORMATION_SCHEMA_PIPE_PROCEDURES_TABLE_MODEL_TO_CHECK_PROGRESS_F1CD852B,
                    procedure.getOperationName(),
                    procedure.getProcId())
                : procedure.getTimeoutDiagnosticMessage()),
        submitted);
  }

  public TShowPipeProceduresResp getPipeProcedures(final TShowPipeProceduresReq req) {
    final Map<Long, AbstractOperatePipeProcedureV2> procedures = new HashMap<>();
    snapshotProcedures().stream()
        .filter(AbstractOperatePipeProcedureV2.class::isInstance)
        .map(AbstractOperatePipeProcedureV2.class::cast)
        .forEach(procedure -> procedures.put(procedure.getProcId(), procedure));
    final Map<String, Boolean> visibilityByName = new HashMap<>();
    final PipeTableResp pipeTableResp;
    try {
      pipeTableResp =
          (PipeTableResp) configManager.getConsensusManager().read(new ShowPipePlanV2());
      for (final PipeMeta pipeMeta : pipeTableResp.getAllPipeMeta()) {
        final PipeStaticMeta meta = pipeMeta.getStaticMeta();
        if (!req.isSetIsTableModel() || meta.visibleUnder(req.isTableModel)) {
          visibilityByName.merge(
              meta.getPipeName(),
              pipeTableResp.isVisible4User(req.userName, meta),
              Boolean::logicalOr);
        }
      }
    } catch (final ConsensusException e) {
      PipeLogger.log(
          LOGGER::warn,
          e,
          ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TShowPipeProceduresResp(res);
    }
    final Set<Long> active = executor.getActivePipeOperationIds();
    return new TShowPipeProceduresResp(RpcUtils.SUCCESS_STATUS)
        .setPipeProcedureInfoList(
            procedures.values().stream()
                .filter(
                    procedure ->
                        isPipeProcedureVisible(procedure, req, pipeTableResp, visibilityByName))
                .sorted(Comparator.comparingLong(Procedure::getProcId))
                .map(
                    procedure -> {
                      final boolean finished = executor.isCompleted(procedure.getProcId());
                      final String progress = procedure.getExecutionStageName();
                      final String state;
                      if (finished) {
                        state = procedure.getState().name();
                      } else if (procedure.isClientOperation()
                          && !active.contains(procedure.getProcId())) {
                        state = "QUEUED";
                      } else {
                        state = progress.startsWith("WAITING_") ? "WAITING" : "RUNNING";
                      }
                      final TPipeProcedureInfo info =
                          new TPipeProcedureInfo(
                                  procedure.getProcId(),
                                  procedure.getOperationName(),
                                  state,
                                  finished ? state : progress)
                              .setPipeName(procedure.getPipeName());
                      if (procedure.hasException()) {
                        info.setErrorMessage(procedure.getException().getMessage());
                      }
                      return info;
                    })
                .collect(Collectors.toList()));
  }

  private static boolean isPipeProcedureVisible(
      final AbstractOperatePipeProcedureV2 procedure,
      final TShowPipeProceduresReq req,
      final PipeTableResp pipeTableResp,
      final Map<String, Boolean> visibilityByName) {
    final Boolean visible = visibilityByName.get(procedure.getPipeName());
    if (Boolean.FALSE.equals(visible)) {
      return false;
    }
    if (procedure instanceof DropPipeProcedureV2 drop && procedure.isClientOperation()) {
      // The DROP retains the original metadata even after the pipe disappears or is recreated.
      final PipeMeta dropped = drop.getPipeMetaToDrop();
      if (dropped != null) {
        final PipeStaticMeta original = dropped.getStaticMeta();
        return (!req.isSetIsTableModel() || original.visibleUnder(req.isTableModel))
            && pipeTableResp.isVisible4User(req.userName, original);
      }
    }
    if (procedure instanceof CreatePipeProcedureV2 create
        && procedure.isClientOperation()
        && !procedure.isSuccess()) {
      // A queued CREATE may not have metadata yet, and rollback can remove persisted metadata.
      final TCreatePipeReq requested = create.getCreatePipeRequestForVisibility();
      final PipeParameters sourceParameters =
          new PipeParameters(requested.getExtractorAttributes());
      return (!req.isSetIsTableModel()
              || VisibilityUtils.isCompatible(
                  VisibilityUtils.calculateFromExtractorParameters(sourceParameters),
                  req.isTableModel))
          && pipeTableResp.isVisible4User(req.userName, requested);
    }
    return Boolean.TRUE.equals(visible);
  }

  private boolean resolveIsTableModel(String pipeName) {
    return configManager.getPipeManager().getPipeTaskCoordinator().resolveIsTableModel(pipeName);
  }

  private TSStatus handleConsensusPipeProcedure(Procedure<?> procedure) {
    TSStatus status = waitingProcedureFinished(procedure);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    } else {
      // if time out, optimistically believe that this procedure will execute successfully.
      if (isProcedureTimeout(status)) {
        return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      }
      // otherwise, some exceptions must have occurred, throw them.
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode())
          .setMessage(wrapTimeoutMessageForPipeProcedure(status));
    }
  }

  public void pipeHandleLeaderChange(
      Map<TConsensusGroupId, Pair<Integer, Integer>> dataRegionGroupToOldAndNewLeaderPairMap) {
    try {
      final long procedureId =
          executor.submitProcedure(
              new PipeHandleLeaderChangeProcedure(dataRegionGroupToOldAndNewLeaderPairMap));
      LOGGER.info(
          ManagerMessages.PIPEHANDLELEADERCHANGEPROCEDURE_WAS_SUBMITTED_PROCEDUREID, procedureId);
    } catch (Exception e) {
      LOGGER.warn(ManagerMessages.PIPEHANDLELEADERCHANGEPROCEDURE_WAS_FAILED_TO_SUBMIT, e);
    }
  }

  public void subscriptionHandleLeaderChange(
      Map<TConsensusGroupId, Pair<Integer, Integer>> regionGroupToOldAndNewLeaderPairMap,
      long runtimeVersion) {
    try {
      final long procedureId =
          executor.submitProcedure(
              new SubscriptionHandleLeaderChangeProcedure(
                  regionGroupToOldAndNewLeaderPairMap, runtimeVersion));
      LOGGER.info(
          ManagerMessages
              .LOG_SUBSCRIPTIONHANDLELEADERCHANGEPROCEDURE_WAS_SUBMITTED_PROCEDUREID_ARG_6DBD6075,
          procedureId);
    } catch (Exception e) {
      LOGGER.warn(
          ManagerMessages.LOG_SUBSCRIPTIONHANDLELEADERCHANGEPROCEDURE_WAS_FAILED_SUBMIT_58FAB03F,
          e);
    }
  }

  public boolean pipeHandleMetaChange(
      boolean needWriteConsensusOnConfigNodes, boolean needPushPipeMetaToDataNodes) {
    try {
      submitPipeHandleMetaChange(needWriteConsensusOnConfigNodes, needPushPipeMetaToDataNodes);
      return true;
    } catch (Exception e) {
      LOGGER.warn(ManagerMessages.PIPEHANDLEMETACHANGEPROCEDURE_WAS_FAILED_TO_SUBMIT, e);
      return false;
    }
  }

  public PipeHandleMetaChangeProcedure submitPipeHandleMetaChange(
      final boolean needWriteConsensusOnConfigNodes, final boolean needPushPipeMetaToDataNodes) {
    final PipeHandleMetaChangeProcedure procedure =
        new PipeHandleMetaChangeProcedure(
            needWriteConsensusOnConfigNodes, needPushPipeMetaToDataNodes);
    final long procedureId = executor.submitProcedure(procedure);
    LOGGER.info(
        ManagerMessages.PIPEHANDLEMETACHANGEPROCEDURE_WAS_SUBMITTED_PROCEDUREID, procedureId);
    return procedure;
  }

  public TSStatus pipeHandleMetaChangeWithBlock(
      boolean needWriteConsensusOnConfigNodes, boolean needPushPipeMetaToDataNodes) {
    try {
      final PipeHandleMetaChangeProcedure procedure =
          submitPipeHandleMetaChange(needWriteConsensusOnConfigNodes, needPushPipeMetaToDataNodes);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus waitForPipeHandleMetaChange(
      final PipeHandleMetaChangeProcedure procedure, final long deadlineNanos)
      throws InterruptedException {
    long remainingNanos = deadlineNanos - System.nanoTime();
    while (remainingNanos > 0
        && executor.isRunning()
        && !executor.isFinished(procedure.getProcId())) {
      TimeUnit.NANOSECONDS.sleep(
          Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(PROCEDURE_WAIT_RETRY_TIMEOUT)));
      remainingNanos = deadlineNanos - System.nanoTime();
    }
    return deadlineNanos - System.nanoTime() <= 0
        ? RpcUtils.getStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT, PROCEDURE_TIMEOUT_MESSAGE)
        : getProcedureStatus(procedure);
  }

  public TSStatus pipeMetaSync() {
    try {
      PipeMetaSyncProcedure procedure = new PipeMetaSyncProcedure();
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus createTopic(TCreateTopicReq req) {
    try {
      injectTreeViewSourceAttributes(req.getTopicAttributes());
      CreateTopicProcedure procedure = new CreateTopicProcedure(req);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.CREATE_TOPIC_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CREATE_TOPIC_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus alterTopic(TAlterTopicReq req) {
    final SubscriptionCoordinator subscriptionCoordinator =
        configManager.getSubscriptionManager().getSubscriptionCoordinator();
    final boolean isTableModel = new TopicConfig(req.getTopicAttributes()).isTableTopic();
    subscriptionCoordinator.lockTopicAlteration(req.getTopicName(), isTableModel);
    boolean isOwnerLeaseRenewalBlocked = false;
    try {
      isOwnerLeaseRenewalBlocked =
          subscriptionCoordinator.blockOwnerLeaseRenewalIfOwnerTransfer(req);
      // Owner transfers wait for the previous owner's lease to drain (lease duration + one
      // heartbeat interval, measured on the ConfigNode clock) inside the call below before the
      // updated meta is built; epoch fencing on DataNodes guarantees correctness in the meantime.
      final TopicMeta updatedTopicMeta =
          subscriptionCoordinator.buildAlteredTopicMetaAfterOwnerLeaseExpired(req);
      if (updatedTopicMeta == null) {
        return new TSStatus(TSStatusCode.ALTER_TOPIC_ERROR.getStatusCode())
            .setMessage(
                String.format(
                    ManagerMessages.FAILED_TO_ALTER_TOPIC_THE_TOPIC_IS_NOT_EXISTED,
                    req.getTopicName()));
      }

      final Map<String, String> attributesBeforeInjection =
          new HashMap<>(updatedTopicMeta.getConfig().getAttribute());
      injectTreeViewSourceAttributes(updatedTopicMeta.getConfig().getAttribute());

      final Map<String, String> updatedTopicAttributes = new HashMap<>();
      if (Objects.nonNull(req.getTopicAttributes())) {
        updatedTopicAttributes.putAll(req.getTopicAttributes());
      }
      updatedTopicMeta
          .getConfig()
          .getAttribute()
          .forEach(
              (key, value) -> {
                if (!attributesBeforeInjection.containsKey(key)
                    || !Objects.equals(attributesBeforeInjection.get(key), value)) {
                  updatedTopicAttributes.put(key, value);
                }
              });

      AlterTopicProcedure procedure =
          new AlterTopicProcedure(updatedTopicMeta, updatedTopicAttributes);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      return new TSStatus(TSStatusCode.ALTER_TOPIC_ERROR.getStatusCode())
          .setMessage(wrapTimeoutMessageForPipeProcedure(status));
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.ALTER_TOPIC_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    } finally {
      if (isOwnerLeaseRenewalBlocked) {
        subscriptionCoordinator.unblockOwnerLeaseRenewal(req.getTopicName(), isTableModel);
      }
      subscriptionCoordinator.unlockTopicAlteration(req.getTopicName(), isTableModel);
    }
  }

  private void injectTreeViewSourceAttributes(final Map<String, String> topicAttributes) {
    if (Objects.isNull(topicAttributes)) {
      return;
    }

    final TopicConfig topicConfig = new TopicConfig(topicAttributes);
    if (!topicConfig.isTableTopic()) {
      return;
    }

    final String database =
        topicConfig.getStringOrDefault(
            TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE);
    final String tableName =
        topicConfig.getStringOrDefault(TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE);
    if (isDefaultTopicPattern(database, TopicConstant.DATABASE_DEFAULT_VALUE)
        || isDefaultTopicPattern(tableName, TopicConstant.TABLE_DEFAULT_VALUE)
        || !isLiteralTopicPattern(database)
        || !isLiteralTopicPattern(tableName)) {
      return;
    }

    final Optional<TsTable> table;
    try {
      table = configManager.getClusterSchemaManager().getTableIfExists(database, tableName);
    } catch (final MetadataException e) {
      LOGGER.debug(
          ManagerMessages
              .LOG_SKIP_INJECTING_TREE_VIEW_SOURCE_ATTRIBUTES_FOR_TOPIC_TABLE_ARG_ARG_BECAUSE_SCHEMA_LOOKUP_FAILED_9816904F,
          database,
          tableName,
          e);
      return;
    }
    table.ifPresent(viewTable -> injectTreeViewSourceAttributes(topicAttributes, viewTable));
  }

  @TestOnly
  static void injectTreeViewSourceAttributes(
      final Map<String, String> topicAttributes, final TsTable table) {
    if (Objects.isNull(topicAttributes)
        || Objects.isNull(table)
        || !TreeViewSchema.isTreeViewTable(table)) {
      return;
    }
    topicAttributes.putIfAbsent(
        PipeSourceConstant.SOURCE_CAPTURE_TREE_KEY, Boolean.TRUE.toString());
    topicAttributes.putIfAbsent(
        PipeSourceConstant.SOURCE_CAPTURE_TABLE_KEY, Boolean.FALSE.toString());
    if (!containsKeyIgnoreCase(topicAttributes, PipeSourceConstant.SOURCE_PATTERN_KEY)
        && !containsKeyIgnoreCase(topicAttributes, PipeSourceConstant.SOURCE_PATH_KEY)
        && !containsKeyIgnoreCase(
            topicAttributes, PipeSourceConstant.SOURCE_PATTERN_INCLUSION_KEY)) {
      topicAttributes.put(
          PipeSourceConstant.SOURCE_PATTERN_INCLUSION_KEY,
          TreeViewSchema.getPrefixPattern(table).toString());
    }
  }

  private static boolean isDefaultTopicPattern(final String pattern, final String defaultPattern) {
    return Objects.isNull(pattern) || defaultPattern.equals(pattern.trim());
  }

  private static boolean isLiteralTopicPattern(final String pattern) {
    final String regexMetaCharacters = ".*+?[](){}\\|^$";
    return Objects.nonNull(pattern)
        && pattern.chars().noneMatch(c -> regexMetaCharacters.indexOf((char) c) >= 0);
  }

  private static boolean containsKeyIgnoreCase(
      final Map<String, String> attributes, final String targetKey) {
    return attributes.keySet().stream().anyMatch(targetKey::equalsIgnoreCase);
  }

  public TSStatus dropTopic(String topicName) {
    try {
      DropTopicProcedure procedure = new DropTopicProcedure(topicName);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.DROP_TOPIC_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.DROP_TOPIC_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus dropTopic(String topicName, boolean isTableModel) {
    try {
      DropTopicProcedure procedure = new DropTopicProcedure(topicName, isTableModel);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.DROP_TOPIC_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.DROP_TOPIC_ERROR.getStatusCode()).setMessage(e.getMessage());
    }
  }

  public TSStatus topicMetaSync() {
    return topicMetaSync(new TopicMetaSyncProcedure());
  }

  public TSStatus topicMetaSync(final TopicMetaSyncProcedure procedure) {
    try {
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus createConsumer(TCreateConsumerReq req) {
    try {
      CreateConsumerProcedure procedure = new CreateConsumerProcedure(req);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.CREATE_CONSUMER_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CREATE_CONSUMER_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus dropConsumer(TCloseConsumerReq req) {
    try {
      DropConsumerProcedure procedure = new DropConsumerProcedure(req);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.DROP_CONSUMER_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.DROP_CONSUMER_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus consumerGroupMetaSync() {
    return consumerGroupMetaSync(new ConsumerGroupMetaSyncProcedure());
  }

  public TSStatus consumerGroupMetaSync(final ConsumerGroupMetaSyncProcedure procedure) {
    try {
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus commitProgressSync() {
    return commitProgressSync(new CommitProgressSyncProcedure());
  }

  public TSStatus commitProgressSync(final CommitProgressSyncProcedure procedure) {
    try {
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else {
        return new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus createSubscription(TSubscribeReq req) {
    try {
      CreateSubscriptionProcedure procedure = new CreateSubscriptionProcedure(req);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else if (isProcedureTimeout(status)) {
        // we assume that a timeout has occurred in the procedure related to the pipe in the
        // subscription procedure
        return new TSStatus(TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      } else {
        return new TSStatus(TSStatusCode.SUBSCRIPTION_SUBSCRIBE_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.SUBSCRIPTION_SUBSCRIBE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus dropSubscription(final TUnsubscribeReq req) {
    try {
      final DropSubscriptionProcedure procedure = new DropSubscriptionProcedure(req);
      executor.submitProcedure(procedure);
      TSStatus status = waitingProcedureFinished(procedure);
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      } else if (isProcedureTimeout(status)) {
        // we assume that a timeout has occurred in the procedure related to the pipe in the
        // subscription procedure
        return new TSStatus(TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      } else {
        return new TSStatus(TSStatusCode.SUBSCRIPTION_UNSUBSCRIBE_ERROR.getStatusCode())
            .setMessage(wrapTimeoutMessageForPipeProcedure(status));
      }
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.SUBSCRIPTION_UNSUBSCRIBE_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus operateAuthPlan(
      AuthorPlan authorPlan, List<TDataNodeConfiguration> dns, boolean isGeneratedByPipe) {
    try {
      AuthOperationProcedure procedure =
          new AuthOperationProcedure(authorPlan, dns, isGeneratedByPipe);
      executor.submitProcedure(procedure);
      return waitingProcedureFinished(procedure);
    } catch (Exception e) {
      return new TSStatus(TSStatusCode.AUTH_OPERATE_EXCEPTION.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  public TSStatus setTTL(SetTTLPlan setTTLPlan, final boolean isGeneratedByPipe) {
    SetTTLProcedure procedure = new SetTTLProcedure(setTTLPlan, isGeneratedByPipe);
    executor.submitProcedure(procedure);
    return waitingProcedureFinished(procedure);
  }

  protected TSStatus waitingProcedureFinished(final Procedure<?> procedure) {
    return waitingProcedureFinished(procedure, PROCEDURE_WAIT_TIME_OUT);
  }

  TSStatus waitForSchemaDeletionIfEnabled(
      final Procedure<?> procedure, final TSStatus asynchronousStatus) {
    if (!CONFIG_NODE_CONFIG.isEnableSyncSchemaDeletion()) {
      return asynchronousStatus;
    }
    return procedure == null
        ? RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR)
        : waitingProcedureFinished(procedure, Long.MAX_VALUE);
  }

  /**
   * Waiting until the specific procedure finished.
   *
   * @param procedure The specific procedure
   * @return TSStatus the running result of this procedure
   */
  protected TSStatus waitingProcedureFinished(
      Procedure<?> procedure, final long procedureWaitRetryTimeout) {
    if (procedure == null) {
      LOGGER.error(
          ManagerMessages.UNEXPECTED_NULL_PROCEDURE_PARAMETERS_FOR_WAITINGPROCEDUREFINISHED);
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR);
    }
    final long startTimeForCurrentProcedure = System.currentTimeMillis();
    while (executor.isRunning()
        && !executor.isFinished(procedure.getProcId())
        && System.currentTimeMillis() - startTimeForCurrentProcedure < procedureWaitRetryTimeout) {
      sleepWithoutInterrupt(PROCEDURE_WAIT_RETRY_TIMEOUT);
    }
    return getProcedureStatus(procedure);
  }

  private TSStatus getProcedureStatus(final Procedure<?> procedure) {
    TSStatus status;
    // Conflict checks can fail before a procedure is assigned a persistent id. In that case the
    // procedure remains at NO_PROC_ID but already carries the user-facing failure.
    // Pipe acknowledgements must wait for durable root cleanup even if shutdown interrupts the
    // wait while the deletion already has a terminal in-memory state.
    if ((procedure instanceof DeleteTimeSeriesProcedure
            && !executor.isFinished(procedure.getProcId()))
        || !procedure.isFinished()
            && !(procedure.getProcId() == Procedure.NO_PROC_ID && procedure.isFailed())) {
      // The procedure is still executing
      status =
          RpcUtils.getStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT, PROCEDURE_TIMEOUT_MESSAGE);
    } else {
      if (procedure.isSuccess()) {
        if (procedure.getResult() != null) {
          status =
              RpcUtils.getStatus(
                  TSStatusCode.SUCCESS_STATUS, Arrays.toString(procedure.getResult()));
        } else {
          status = StatusUtils.OK;
        }
      } else {
        if (procedure.getException().getCause() instanceof IoTDBException) {
          final IoTDBException e = (IoTDBException) procedure.getException().getCause();
          if (e instanceof BatchProcessException) {
            status =
                RpcUtils.getStatus(
                    Arrays.stream(((BatchProcessException) e).getFailingStatus())
                        .collect(Collectors.toList()));
          } else {
            status = RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
          }
        } else {
          status =
              RpcUtils.getStatus(
                  TSStatusCode.EXECUTE_STATEMENT_ERROR, procedure.getException().getMessage());
        }
      }
    }
    return status;
  }

  private static boolean isProcedureTimeout(final TSStatus status) {
    return status.getCode() == TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode();
  }

  private static String wrapTimeoutMessageForPipeProcedure(final TSStatus status) {
    if (isProcedureTimeout(status)) {
      return String.format(
          ManagerMessages
              .MESSAGE_ARG_PLEASE_MANUALLY_CHECK_LATER_WHETHER_THE_PROCEDURE_IS_EXECUTED_SUCCESSFULLY_A82B739D,
          status.getMessage());
    }
    return status.getMessage();
  }

  public static void sleepWithoutInterrupt(final long timeToSleep) {
    long currentTime = System.currentTimeMillis();
    final long endTime = timeToSleep + currentTime;
    boolean interrupted = false;
    while (currentTime < endTime) {
      try {
        Thread.sleep(endTime - currentTime);
      } catch (final InterruptedException e) {
        interrupted = true;
      }
      currentTime = System.currentTimeMillis();
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  public TSStatus createTable(final String database, final TsTable table) {
    return executeWithoutDuplicate(
        database,
        table,
        table.getTableName(),
        null,
        ProcedureType.CREATE_TABLE_PROCEDURE,
        new CreateTableProcedure(database, table, false));
  }

  public TSStatus createTableView(
      final String database, final TsTable table, final boolean replace) {
    return executeWithoutDuplicate(
        database,
        table,
        table.getTableName(),
        null,
        ProcedureType.CREATE_TABLE_VIEW_PROCEDURE,
        new CreateTableViewProcedure(database, table, replace, false));
  }

  public TSStatus alterTableAddColumn(final TAlterOrDropTableReq req) {
    return alterTableAddColumn(req, null);
  }

  TSStatus alterTableAddColumn(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final boolean isView = req.isSetIsView() && req.isIsView();
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        null,
        req.queryId,
        isView ? ProcedureType.ADD_VIEW_COLUMN_PROCEDURE : ProcedureType.ADD_TABLE_COLUMN_PROCEDURE,
        isView
            ? new AddViewColumnProcedure(
                req.database,
                req.tableName,
                req.queryId,
                TsTableColumnSchemaUtil.deserializeColumnSchemaList(req.updateInfo),
                false)
            : new AddTableColumnProcedure(
                req.database,
                req.tableName,
                req.queryId,
                TsTableColumnSchemaUtil.deserializeColumnSchemaList(req.updateInfo),
                false),
        null,
        tracker);
  }

  public TAutoSyncViewColumnsResp autoSyncViewColumns(TAutoSyncViewColumnsReq req) {
    if (req == null || !req.isSetViewInfos()) {
      return new TAutoSyncViewColumnsResp(RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER));
    }

    final List<TAutoSyncViewColumnsFailure> failedViews = new ArrayList<>();
    final List<Pair<TAlterOrDropTableReq, Procedure<ConfigNodeProcedureEnv>>> procedures =
        new ArrayList<>();
    // The requests which overlapped with another task on the same table, together with the status
    // of the last submission attempt, see processOverlappingTask.
    final List<Pair<TAlterOrDropTableReq, TSStatus>> overlappingReqs = new ArrayList<>();

    // Submit every view before waiting, so procedures for different views can run concurrently.
    for (final TAlterOrDropTableReq addColumnReq : req.getViewInfos()) {
      if (!isAddViewColumnReq(addColumnReq)) {
        failedViews.add(illegalAddViewColumnFailure(addColumnReq));
        continue;
      }

      final TSStatus submissionStatus = submitAddViewColumn(addColumnReq, procedures, failedViews);
      if (submissionStatus.getCode() == TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()) {
        overlappingReqs.add(new Pair<>(addColumnReq, submissionStatus));
      }
    }

    processOverlappingTask(overlappingReqs, procedures, failedViews);

    final long waitDeadline = System.currentTimeMillis() + ADD_VIEW_COLUMN_WAIT_TIME_OUT_MS;
    for (final Pair<TAlterOrDropTableReq, Procedure<ConfigNodeProcedureEnv>> procedure :
        procedures) {
      final long remainingWaitTime = Math.max(0, waitDeadline - System.currentTimeMillis());
      final TSStatus status = waitingProcedureFinished(procedure.getRight(), remainingWaitTime);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        failedViews.add(
            new TAutoSyncViewColumnsFailure(
                procedure.getLeft().database, procedure.getLeft().tableName, status));
      }
    }

    final TSStatus status = failedViews.isEmpty() ? StatusUtils.OK : StatusUtils.INTERNAL_ERROR;
    final TAutoSyncViewColumnsResp response = new TAutoSyncViewColumnsResp(status);
    if (!failedViews.isEmpty()) {
      response.setFailedViews(failedViews);
    }
    return response;
  }

  /** Whether the request carries everything an add-column operation on a view needs. */
  private static boolean isAddViewColumnReq(final @Nullable TAlterOrDropTableReq addColumnReq) {
    return Objects.nonNull(addColumnReq)
        && addColumnReq.isSetDatabase()
        && addColumnReq.isSetTableName()
        && addColumnReq.isSetQueryId()
        && addColumnReq.isSetOperationType()
        && addColumnReq.getOperationType()
            == AlterOrDropTableOperationType.ADD_COLUMN.getTypeValue()
        && addColumnReq.isSetUpdateInfo()
        && addColumnReq.isSetIsView()
        && addColumnReq.isIsView();
  }

  private static TAutoSyncViewColumnsFailure illegalAddViewColumnFailure(
      final TAlterOrDropTableReq addColumnReq) {
    return new TAutoSyncViewColumnsFailure(
        Objects.isNull(addColumnReq) ? "" : Objects.toString(addColumnReq.getDatabase(), ""),
        Objects.isNull(addColumnReq) ? "" : Objects.toString(addColumnReq.getTableName(), ""),
        RpcUtils.getStatus(TSStatusCode.ILLEGAL_PARAMETER));
  }

  /**
   * Submits the add-column procedure of one view and settles everything but an overlap with another
   * task on the same table.
   */
  private TSStatus submitAddViewColumn(
      final TAlterOrDropTableReq addColumnReq,
      final List<Pair<TAlterOrDropTableReq, Procedure<ConfigNodeProcedureEnv>>> procedures,
      final List<TAutoSyncViewColumnsFailure> failedViews) {
    final AddViewColumnProcedure procedure;
    procedure =
        new AddViewColumnProcedure(
            addColumnReq.database,
            addColumnReq.tableName,
            addColumnReq.queryId,
            Collections.emptyList(),
            false);

    final Pair<TSStatus, Long> submissionResult =
        executeWithoutDuplicateWithoutWaiting(
            addColumnReq.database,
            null,
            addColumnReq.tableName,
            null,
            addColumnReq.queryId,
            ProcedureType.ADD_VIEW_COLUMN_PROCEDURE,
            procedure,
            proc -> {
              if (proc instanceof AddViewColumnProcedure) {
                ((AddViewColumnProcedure) proc)
                    .setAddedColumnList(
                        TsTableColumnSchemaUtil.deserializeColumnSchemaList(
                            addColumnReq.updateInfo));
              }
            });
    final TSStatus status = submissionResult.getLeft();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      procedures.add(new Pair<>(addColumnReq, procedure));
    } else if (status.getCode() == TSStatusCode.REPEATED_WITH_EXISTING_TASK.getStatusCode()) {
      final Procedure<ConfigNodeProcedureEnv> repeatedProcedure =
          executor.getProcedures().get(submissionResult.getRight());
      // null means the procedure could have finished at this moment
      if (Objects.isNull(repeatedProcedure)) {
        failedViews.add(
            new TAutoSyncViewColumnsFailure(
                addColumnReq.database,
                addColumnReq.tableName,
                RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR)));
      } else {
        procedures.add(new Pair<>(addColumnReq, repeatedProcedure));
      }
    } else if (status.getCode() != TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()) {
      failedViews.add(
          new TAutoSyncViewColumnsFailure(addColumnReq.database, addColumnReq.tableName, status));
    }
    return status;
  }

  /**
   * Retries the requests which overlapped with another task on the same table, A request which
   * still overlaps after the last round is reported as a failure, with the status of its last
   * attempt.
   */
  private void processOverlappingTask(
      final List<Pair<TAlterOrDropTableReq, TSStatus>> overlappingReqs,
      final List<Pair<TAlterOrDropTableReq, Procedure<ConfigNodeProcedureEnv>>> procedures,
      final List<TAutoSyncViewColumnsFailure> failedViews) {
    List<Pair<TAlterOrDropTableReq, TSStatus>> pending = overlappingReqs;
    for (int round = 0; round < OVERLAP_RETRY_ROUNDS && !pending.isEmpty(); round++) {
      try {
        Thread.sleep(OVERLAP_RETRY_WAIT_MS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      final List<Pair<TAlterOrDropTableReq, TSStatus>> stillOverlapping =
          new ArrayList<>(pending.size());
      for (final Pair<TAlterOrDropTableReq, TSStatus> request : pending) {
        final TSStatus status = submitAddViewColumn(request.getLeft(), procedures, failedViews);
        if (status.getCode() == TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()) {
          stillOverlapping.add(new Pair<>(request.getLeft(), status));
        }
      }
      pending = stillOverlapping;
    }

    for (final Pair<TAlterOrDropTableReq, TSStatus> request : pending) {
      failedViews.add(
          new TAutoSyncViewColumnsFailure(
              request.getLeft().database, request.getLeft().tableName, request.getRight()));
    }
  }

  public TSStatus alterTableSetProperties(final TAlterOrDropTableReq req) {
    return alterTableSetProperties(req, null);
  }

  TSStatus alterTableSetProperties(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final boolean isView = req.isSetIsView() && req.isIsView();
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        null,
        req.queryId,
        isView
            ? ProcedureType.SET_VIEW_PROPERTIES_PROCEDURE
            : ProcedureType.SET_TABLE_PROPERTIES_PROCEDURE,
        isView
            ? new SetViewPropertiesProcedure(
                req.database,
                req.tableName,
                req.queryId,
                ReadWriteIOUtils.readMap(req.updateInfo),
                false)
            : new SetTablePropertiesProcedure(
                req.database,
                req.tableName,
                req.queryId,
                ReadWriteIOUtils.readMap(req.updateInfo),
                false),
        null,
        tracker);
  }

  public TSStatus alterTableSetColumnProperties(final TAlterOrDropTableReq req) {
    return alterTableSetColumnProperties(req, null);
  }

  TSStatus alterTableSetColumnProperties(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final String columnName = ReadWriteIOUtils.readString(req.updateInfo);
    final SetTableColumnPropertiesProcedure procedure =
        new SetTableColumnPropertiesProcedure(
            req.database,
            req.tableName,
            columnName,
            req.queryId,
            ReadWriteIOUtils.readMap(req.updateInfo),
            false);
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        null,
        req.queryId,
        ProcedureType.SET_TABLE_COLUMN_PROPERTIES_PROCEDURE,
        procedure,
        null,
        tracker);
  }

  public TSStatus alterTableRenameColumn(final TAlterOrDropTableReq req) {
    return alterTableRenameColumn(req, null);
  }

  TSStatus alterTableRenameColumn(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final boolean isView = req.isSetIsView() && req.isIsView();
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        null,
        req.queryId,
        isView
            ? ProcedureType.RENAME_VIEW_COLUMN_PROCEDURE
            : ProcedureType.RENAME_TABLE_COLUMN_PROCEDURE,
        isView
            ? new RenameViewColumnProcedure(
                req.database,
                req.tableName,
                req.queryId,
                ReadWriteIOUtils.readString(req.updateInfo),
                ReadWriteIOUtils.readString(req.updateInfo),
                false)
            : new RenameTableColumnProcedure(
                req.database,
                req.tableName,
                req.queryId,
                ReadWriteIOUtils.readString(req.updateInfo),
                ReadWriteIOUtils.readString(req.updateInfo),
                false),
        null,
        tracker);
  }

  private List<Procedure<?>> snapshotProcedures() {
    // Root cleanup inserts into completed before removing from the active map. Fully snapshot the
    // active map first, so a completion between these reads is visible in at least one snapshot.
    final List<Procedure<?>> procedures = new ArrayList<>(executor.getProcedures().values());
    procedures.addAll(executor.getCompletedProcedures());
    return procedures;
  }

  private TSStatus checkTableDeletionTarget(
      final String database, final String tableName, final boolean isView) {
    try {
      final Optional<Pair<TsTable, TableNodeStatus>> table =
          configManager.getClusterSchemaManager().getTableAndStatusIfExists(database, tableName);
      if (table.isEmpty()) {
        final TableNotExistsException e = new TableNotExistsException(database, tableName);
        return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }
      if (!isView && table.get().getRight() == TableNodeStatus.PRE_DELETE) {
        return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
      }
      final Optional<Pair<TSStatus, TsTable>> viewCheck =
          ClusterSchemaManager.checkTable4View(database, table.get().getLeft(), isView);
      if (viewCheck.isPresent()) {
        return viewCheck.get().getLeft();
      }
      if (table.get().getRight() != TableNodeStatus.USING) {
        return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
      }
      return StatusUtils.OK;
    } catch (final MetadataException e) {
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  private TSStatus checkTableColumnDeletionTarget(
      final String database,
      final String tableName,
      final String columnName,
      final boolean isView) {
    try {
      final Optional<Pair<TsTable, TableNodeStatus>> table =
          configManager.getClusterSchemaManager().getTableAndStatusIfExists(database, tableName);
      if (table.isEmpty()) {
        final TableNotExistsException e = new TableNotExistsException(database, tableName);
        return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }
      if (table.get().getRight() != TableNodeStatus.USING) {
        return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
      }
      final Optional<Pair<TSStatus, TsTable>> viewCheck =
          ClusterSchemaManager.checkTable4View(database, table.get().getLeft(), isView);
      if (viewCheck.isPresent()) {
        return viewCheck.get().getLeft();
      }
      final TsTableColumnSchema column = table.get().getLeft().getColumnSchema(columnName);
      if (column == null) {
        final ColumnNotExistsException e =
            new ColumnNotExistsException(database, tableName, columnName);
        return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }
      if (column.getColumnCategory() == TsTableColumnCategory.TAG
          || column.getColumnCategory() == TsTableColumnCategory.TIME) {
        return RpcUtils.getStatus(
            TSStatusCode.SEMANTIC_ERROR,
            ConfigNodeMessages.DROPPING_TAG_OR_TIME_COLUMN_IS_NOT_SUPPORTED);
      }
      return StatusUtils.OK;
    } catch (final MetadataException e) {
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  private Procedure<?> tableProcedure(
      String queryId, Class<? extends AbstractAlterOrDropTableProcedure> type) {
    return snapshotProcedures().stream()
        .filter(p -> p.getClass() == type)
        .map(p -> (AbstractAlterOrDropTableProcedure<?>) p)
        .filter(p -> queryId.equals(p.getQueryId()))
        .findFirst()
        .orElse(null);
  }

  public TSStatus alterTableDropColumn(final TAlterOrDropTableReq req) {
    return alterTableDropColumn(req, null);
  }

  TSStatus alterTableDropColumn(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final String columnName = ReadWriteIOUtils.readString(req.updateInfo);
    if (req.isSetIsView() && req.isIsView()) {
      return executeWithoutDuplicate(
          req.database,
          null,
          req.tableName,
          null,
          req.queryId,
          ProcedureType.DROP_VIEW_COLUMN_PROCEDURE,
          new DropViewColumnProcedure(req.database, req.tableName, req.queryId, columnName, false),
          () -> checkTableColumnDeletionTarget(req.database, req.tableName, columnName, true),
          tracker);
    }
    Procedure<?> procedureToWait = null;
    TSStatus asynchronousStatus = StatusUtils.OK;
    synchronized (this) {
      if (!executor.isRunning()) {
        return RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP);
      }
      final Procedure<?> completedProcedure =
          tableProcedure(req.queryId, DropTableColumnProcedure.class);
      if (completedProcedure != null) {
        procedureToWait = completedProcedure;
        markSubmitted(tracker);
        asynchronousStatus =
            RpcUtils.getStatus(
                TSStatusCode.SUCCESS_STATUS,
                String.format(
                    ManagerMessages
                        .MESSAGE_COLUMN_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_COLUMN_PROCEDURES_TO_CHECK_ITS_PROGRESS_41DCFDC3,
                    completedProcedure.getProcId()));
      } else {
        final Pair<Procedure<?>, Boolean> duplicate =
            findDuplicateTableTask(
                req.database,
                null,
                req.tableName,
                null,
                req.queryId,
                ProcedureType.DROP_TABLE_COLUMN_PROCEDURE);
        if (duplicate.getLeft() != null) {
          procedureToWait = duplicate.getLeft();
          markSubmitted(tracker);
          asynchronousStatus =
              RpcUtils.getStatus(
                  TSStatusCode.SUCCESS_STATUS,
                  String.format(
                      ManagerMessages
                          .MESSAGE_COLUMN_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_COLUMN_PROCEDURES_TO_CHECK_ITS_PROGRESS_41DCFDC3,
                      duplicate.getLeft().getProcId()));
        } else if (Boolean.TRUE.equals(duplicate.getRight())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        } else {
          final TSStatus precheckStatus =
              checkTableColumnDeletionTarget(req.database, req.tableName, columnName, false);
          if (precheckStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return precheckStatus;
          }
          final DropTableColumnProcedure procedure =
              new DropTableColumnProcedure(
                  req.database, req.tableName, req.queryId, columnName, false);
          try {
            executor.submitProcedureAndPersist(procedure);
            markSubmitted(tracker);
            procedureToWait = procedure;
            asynchronousStatus =
                RpcUtils.getStatus(
                    TSStatusCode.SUCCESS_STATUS,
                    String.format(
                        ManagerMessages
                            .MESSAGE_COLUMN_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_COLUMN_PROCEDURES_TO_CHECK_ITS_PROGRESS_41DCFDC3,
                        procedure.getProcId()));
          } catch (Exception e) {
            return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
          }
        }
      }
    }
    return waitForSchemaDeletionIfEnabled(procedureToWait, asynchronousStatus);
  }

  public TSStatus alterTableColumnDataType(TAlterOrDropTableReq req) {
    return alterTableColumnDataType(req, null);
  }

  TSStatus alterTableColumnDataType(
      TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        null,
        req.queryId,
        ProcedureType.ALTER_TABLE_COLUMN_DATATYPE_PROCEDURE,
        new AlterTableColumnDataTypeProcedure(
            req.database,
            req.tableName,
            req.queryId,
            ReadWriteIOUtils.readVarIntString(req.updateInfo),
            TSDataType.deserialize(req.updateInfo.get()),
            false),
        null,
        tracker);
  }

  public TSStatus dropTable(final TAlterOrDropTableReq req) {
    return dropTable(req, null);
  }

  TSStatus dropTable(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final boolean isView = req.isSetIsView() && req.isIsView();
    if (isView) {
      return executeWithoutDuplicate(
          req.database,
          null,
          req.tableName,
          null,
          req.queryId,
          ProcedureType.DROP_VIEW_PROCEDURE,
          new DropViewProcedure(req.database, req.tableName, req.queryId, false),
          () -> checkTableDeletionTarget(req.database, req.tableName, true),
          tracker);
    }
    Procedure<?> procedureToWait = null;
    TSStatus asynchronousStatus = StatusUtils.OK;
    synchronized (this) {
      if (!executor.isRunning()) {
        return RpcUtils.getStatus(TSStatusCode.CONFIG_NODE_LEADER_WARMING_UP);
      }
      final Procedure<?> completedProcedure = tableProcedure(req.queryId, DropTableProcedure.class);
      if (completedProcedure != null) {
        procedureToWait = completedProcedure;
        markSubmitted(tracker);
        asynchronousStatus =
            RpcUtils.getStatus(
                TSStatusCode.SUCCESS_STATUS,
                String.format(
                    ManagerMessages
                        .MESSAGE_TABLE_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_PROCEDURES_TO_CHECK_ITS_PROGRESS_D7AB21D3,
                    completedProcedure.getProcId()));
      } else {
        final Pair<Procedure<?>, Boolean> duplicate =
            findDuplicateTableTask(
                req.database,
                null,
                req.tableName,
                null,
                req.queryId,
                ProcedureType.DROP_TABLE_PROCEDURE);
        if (duplicate.getLeft() != null) {
          procedureToWait = duplicate.getLeft();
          markSubmitted(tracker);
          asynchronousStatus =
              RpcUtils.getStatus(
                  TSStatusCode.SUCCESS_STATUS,
                  String.format(
                      ManagerMessages
                          .MESSAGE_TABLE_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_PROCEDURES_TO_CHECK_ITS_PROGRESS_D7AB21D3,
                      duplicate.getLeft().getProcId()));
        } else if (Boolean.TRUE.equals(duplicate.getRight())) {
          return RpcUtils.getStatus(TSStatusCode.OVERLAP_WITH_EXISTING_TASK);
        } else {
          final TSStatus precheckStatus =
              checkTableDeletionTarget(req.database, req.tableName, false);
          if (precheckStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return precheckStatus;
          }
          final Procedure<ConfigNodeProcedureEnv> procedure =
              new DropTableProcedure(req.database, req.tableName, req.queryId, false);
          try {
            executor.submitProcedureAndPersist(procedure);
            markSubmitted(tracker);
            procedureToWait = procedure;
            asynchronousStatus =
                RpcUtils.getStatus(
                    TSStatusCode.SUCCESS_STATUS,
                    String.format(
                        ManagerMessages
                            .MESSAGE_TABLE_DELETION_TASK_ARG_HAS_BEEN_SUBMITTED_FOR_ASYNCHRONOUS_EXECUTION_QUERY_INFORMATION_SCHEMA_DROP_TABLE_PROCEDURES_TO_CHECK_ITS_PROGRESS_D7AB21D3,
                        procedure.getProcId()));
          } catch (final Exception e) {
            return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
          }
        }
      }
    }
    return waitForSchemaDeletionIfEnabled(procedureToWait, asynchronousStatus);
  }

  public TSStatus renameTable(final TAlterOrDropTableReq req) {
    return renameTable(req, null);
  }

  TSStatus renameTable(
      final TAlterOrDropTableReq req, final @Nullable ProcedureSubmissionTracker tracker) {
    final boolean isView = req.isSetIsView() && req.isIsView();
    final String newName = ReadWriteIOUtils.readString(req.updateInfo);
    return executeWithoutDuplicate(
        req.database,
        null,
        req.tableName,
        newName,
        req.queryId,
        isView ? ProcedureType.RENAME_VIEW_PROCEDURE : ProcedureType.RENAME_TABLE_PROCEDURE,
        isView
            ? new RenameViewProcedure(req.database, req.tableName, req.queryId, newName, false)
            : new RenameTableProcedure(req.database, req.tableName, req.queryId, newName, false),
        null,
        tracker);
  }

  private static void markSubmitted(final @Nullable ProcedureSubmissionTracker tracker) {
    if (tracker != null) {
      tracker.markSubmitted();
    }
  }

  public TDeleteTableDeviceResp deleteDevices(
      final TDeleteTableDeviceReq req, final boolean isGeneratedByPipe) {
    DeleteDevicesProcedure procedure = null;
    final Procedure<?> procedureToWait;
    synchronized (this) {
      final Pair<Long, Boolean> procedureIdDuplicatePair =
          checkDuplicateTableTask(
              req.database,
              null,
              req.tableName,
              null,
              req.queryId,
              ProcedureType.DELETE_DEVICES_PROCEDURE);
      final long procedureId = procedureIdDuplicatePair.getLeft();

      if (procedureId == -1) {
        if (Boolean.TRUE.equals(procedureIdDuplicatePair.getRight())) {
          return new TDeleteTableDeviceResp(
              RpcUtils.getStatus(
                  TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
                  ManagerMessages
                      .EXCEPTION_SOME_OTHER_TASK_IS_OPERATING_TABLE_WITH_SAME_NAME_2959424C));
        }
        procedure =
            new DeleteDevicesProcedure(
                req.database,
                req.tableName,
                req.queryId,
                req.getPatternInfo(),
                req.getFilterInfo(),
                req.getModInfo(),
                isGeneratedByPipe);
        this.executor.submitProcedure(procedure);
        procedureToWait = procedure;
      } else {
        procedureToWait = executor.getProcedures().get(procedureId);
      }
    }
    final TSStatus status = waitingProcedureFinished(procedureToWait);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new TDeleteTableDeviceResp(StatusUtils.OK)
          .setDeletedNum(
              Optional.ofNullable(procedure)
                  .map(DeleteDevicesProcedure::getDeletedDevicesNum)
                  .orElse(-1L));
    } else {
      return new TDeleteTableDeviceResp(status);
    }
  }

  // only care about the AbstractAlterOrDropTableProcedure(except the drop table/view)
  // and the DeleteDatabaseProcedure
  public Map<String, List<String>> getAllExecutingTables() {
    final Map<String, List<String>> result = new HashMap<>();
    for (final Procedure<?> procedure : executor.getProcedures().values()) {
      if (procedure.isFinished()) {
        continue;
      }
      // the table with pre-delete status will be collected by getAllPreDeleteTables()
      if (procedure instanceof DropTableProcedure) {
        continue;
      }
      // CreateTableOrViewProcedure is covered by the default process, thus we can ignore it here
      // Note that if a table is creating there will not be a working table, and the DN will either
      // be updated by commit or fetch the CN tables
      // And it won't be committed by other procedures because:
      // if the preUpdate of other procedure has failed there will not be any commit here
      // if it succeeded then it will go to the normal process and will not leave any problems
      if (procedure instanceof AbstractAlterOrDropTableProcedure) {
        result
            .computeIfAbsent(
                ((AbstractAlterOrDropTableProcedure<?>) procedure).getDatabase(),
                k -> new ArrayList<>())
            .add(((AbstractAlterOrDropTableProcedure<?>) procedure).getTableName());
      }
      if (procedure instanceof DeleteDatabaseProcedure
          && ((DeleteDatabaseProcedure) procedure).getDeleteDatabaseSchema().isIsTableModel()) {
        result.put(((DeleteDatabaseProcedure) procedure).getDatabase(), null);
      }
    }
    return result;
  }

  /** Returns running drops and completed results retained by the executor's shared TTL cleaner. */
  public List<TDropTableProcedureInfo> getDropTableProcedures() {
    final Map<Long, DropTableProcedure> dropProcedures = new HashMap<>();
    snapshotProcedures().stream()
        .filter(
            procedure ->
                procedure instanceof DropTableProcedure
                    && !(procedure instanceof DropViewProcedure))
        .map(procedure -> (DropTableProcedure) procedure)
        .forEach(procedure -> dropProcedures.put(procedure.getProcId(), procedure));
    dropProcedures.values().stream()
        .filter(procedure -> !procedure.isFinished() || procedure.hasPendingCleanup())
        .forEach(DropTableProcedure::updateModFileProgress);
    return dropProcedures.values().stream()
        .map(
            procedure -> {
              final TDropTableProcedureInfo info =
                  new TDropTableProcedureInfo(
                      procedure.getDatabase(),
                      procedure.getTableName(),
                      procedure.getProcId(),
                      procedure.getState().name(),
                      procedure.getDropProgress());
              final TDropTableModProgress modProgress = procedure.getModFileProgress();
              if (modProgress != null) {
                info.setWrittenModFileCount(modProgress.getWrittenModFileCount());
                if (modProgress.isSetRemainingModFileCount()) {
                  info.setRemainingModFileCount(modProgress.getRemainingModFileCount());
                }
              }
              if (procedure.isSuccess()) {
                info.setRemainingModFileCount(0);
              }
              if (procedure.hasException()) {
                info.setErrorMessage(procedure.getException().getMessage());
              }
              return info;
            })
        .collect(Collectors.toList());
  }

  /** Returns running drops and completed results retained by the executor's shared TTL cleaner. */
  public List<TDropTableProcedureInfo> getDropTableColumnProcedures() {
    final Map<Long, DropTableColumnProcedure> dropProcedures = new HashMap<>();
    snapshotProcedures().stream()
        .filter(
            procedure ->
                procedure instanceof DropTableColumnProcedure
                    && !(procedure instanceof DropViewColumnProcedure))
        .map(procedure -> (DropTableColumnProcedure) procedure)
        .forEach(procedure -> dropProcedures.put(procedure.getProcId(), procedure));
    dropProcedures.values().stream()
        .filter(procedure -> !procedure.isFinished() || procedure.hasPendingCleanup())
        .forEach(DropTableColumnProcedure::updateModFileProgress);
    return dropProcedures.values().stream()
        .map(
            procedure -> {
              // Read progress before the terminal-state guard: execution may finish between reads.
              final String progress = procedure.getDropProgress();
              final ProcedureState state = procedure.getState();
              final boolean terminal =
                  state == ProcedureState.SUCCESS || state == ProcedureState.ROLLEDBACK;
              final boolean finalizing = terminal && !executor.isCompleted(procedure.getProcId());
              final TDropTableProcedureInfo info =
                  new TDropTableProcedureInfo(
                          procedure.getDatabase(),
                          procedure.getTableName(),
                          procedure.getProcId(),
                          finalizing ? ProcedureState.RUNNABLE.name() : state.name(),
                          finalizing ? "FINALIZING" : terminal ? state.name() : progress)
                      .setColumnName(procedure.getColumnName());
              final TDropTableModProgress modProgress = procedure.getModFileProgress();
              if (modProgress != null) {
                info.setWrittenModFileCount(modProgress.getWrittenModFileCount());
                if (modProgress.isSetRemainingModFileCount()) {
                  info.setRemainingModFileCount(modProgress.getRemainingModFileCount());
                }
              }
              if (procedure.isSuccess()) {
                info.setRemainingModFileCount(0);
              }
              if (procedure.hasException()) {
                info.setErrorMessage(procedure.getException().getMessage());
              }
              return info;
            })
        .collect(Collectors.toList());
  }

  public TSStatus executeWithoutDuplicate(
      final String database,
      final TsTable table,
      final String tableName,
      final String queryId,
      final ProcedureType thisType,
      final Procedure<ConfigNodeProcedureEnv> procedure) {
    return executeWithoutDuplicate(database, table, tableName, null, queryId, thisType, procedure);
  }

  public TSStatus executeWithoutDuplicate(
      final String database,
      final TsTable table,
      final String tableName,
      final @Nullable String newName,
      final String queryId,
      final ProcedureType thisType,
      final Procedure<ConfigNodeProcedureEnv> procedure) {
    return executeWithoutDuplicate(
        database, table, tableName, newName, queryId, thisType, procedure, null, null);
  }

  private TSStatus executeWithoutDuplicate(
      final String database,
      final TsTable table,
      final String tableName,
      final @Nullable String newName,
      final String queryId,
      final ProcedureType thisType,
      final Procedure<ConfigNodeProcedureEnv> procedure,
      final @Nullable Supplier<TSStatus> preEnqueueCheck,
      final @Nullable ProcedureSubmissionTracker tracker) {
    final Procedure<?> procedureToWait;
    synchronized (this) {
      final Pair<Long, Boolean> procedureIdDuplicatePair =
          checkDuplicateTableTask(database, table, tableName, newName, queryId, thisType);
      final long procedureId = procedureIdDuplicatePair.getLeft();

      if (procedureId == -1) {
        if (Boolean.TRUE.equals(procedureIdDuplicatePair.getRight())) {
          return RpcUtils.getStatus(
              TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
              ManagerMessages.EXCEPTION_SOME_OTHER_TASK_IS_OPERATING_TABLE_WITH_SAME_NAME_2959424C);
        }
        if (preEnqueueCheck != null) {
          final TSStatus precheckStatus = preEnqueueCheck.get();
          if (precheckStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return precheckStatus;
          }
        }
        this.executor.submitProcedure(procedure);
        markSubmitted(tracker);
        procedureToWait = procedure;
      } else {
        procedureToWait = executor.getProcedures().get(procedureId);
        markSubmitted(tracker);
      }
    }
    return waitingProcedureFinished(procedureToWait);
  }

  public Pair<TSStatus, Long> executeWithoutDuplicateWithoutWaiting(
      final String database,
      final TsTable table,
      final String tableName,
      final @Nullable String newName,
      final String queryId,
      final ProcedureType thisType,
      final Procedure<ConfigNodeProcedureEnv> procedure,
      final Consumer<Procedure<ConfigNodeProcedureEnv>> consumer) {
    final long procedureId;
    synchronized (this) {
      final Pair<Long, Boolean> procedureIdDuplicatePair =
          checkDuplicateTableTask(database, table, tableName, newName, queryId, thisType);
      procedureId = procedureIdDuplicatePair.getLeft();
      if (procedureId == -1) {
        if (Boolean.TRUE.equals(procedureIdDuplicatePair.getRight())) {
          TSStatus status =
              RpcUtils.getStatus(
                  TSStatusCode.OVERLAP_WITH_EXISTING_TASK,
                  ManagerMessages
                      .EXCEPTION_SOME_OTHER_TASK_IS_OPERATING_TABLE_WITH_SAME_NAME_2959424C);
          return new Pair<>(status, -1L);
        }
        consumer.accept(procedure);
        this.executor.submitProcedure(procedure);
        return new Pair<>(StatusUtils.OK, procedure.getProcId());
      } else {
        TSStatus status = RpcUtils.getStatus(TSStatusCode.REPEATED_WITH_EXISTING_TASK, "");
        return new Pair<>(status, procedureId);
      }
    }
  }

  public Pair<Long, Boolean> checkDuplicateTableTask(
      final @Nonnull String database,
      final TsTable table,
      final String tableName,
      final String newName,
      final String queryId,
      final ProcedureType thisType) {
    final Pair<Procedure<?>, Boolean> duplicate =
        findDuplicateTableTask(database, table, tableName, newName, queryId, thisType);
    return new Pair<>(
        duplicate.getLeft() == null ? -1L : duplicate.getLeft().getProcId(), duplicate.getRight());
  }

  private Pair<Procedure<?>, Boolean> findDuplicateTableTask(
      final @Nonnull String database,
      final TsTable table,
      final String tableName,
      final String newName,
      final String queryId,
      final ProcedureType thisType) {
    if (hasOtherPendingFullDatabaseTimeSeriesDeletion(database, queryId, thisType)) {
      return new Pair<>(null, true);
    }
    ProcedureType type;
    for (final Procedure<?> procedure : executor.getProcedures().values()) {
      type = ProcedureFactory.getProcedureType(procedure);
      if (type == null
          || (procedure.isFinished()
              && !(procedure instanceof DropTableColumnProcedure
                  && !(procedure instanceof DropViewColumnProcedure)))) {
        continue;
      }
      // A table shall not be concurrently operated or else the dataNode cache
      // may record fake values
      switch (type) {
        case CREATE_TABLE_PROCEDURE:
        case CREATE_TABLE_VIEW_PROCEDURE:
          final CreateTableProcedure createTableProcedure = (CreateTableProcedure) procedure;
          if (type == thisType && Objects.equals(table, createTableProcedure.getTable())) {
            return new Pair<>(procedure, false);
          }
          // tableName == null indicates delete database procedure
          if (database.equals(createTableProcedure.getDatabase())
              && (Objects.isNull(tableName)
                  || Objects.equals(tableName, createTableProcedure.getTable().getTableName())
                  || Objects.nonNull(newName)
                      && Objects.equals(newName, createTableProcedure.getTable().getTableName()))) {
            return new Pair<>(null, true);
          }
          break;
        case ADD_TABLE_COLUMN_PROCEDURE:
        case ADD_VIEW_COLUMN_PROCEDURE:
        case SET_TABLE_PROPERTIES_PROCEDURE:
        case SET_VIEW_PROPERTIES_PROCEDURE:
        case SET_TABLE_COLUMN_PROPERTIES_PROCEDURE:
        case RENAME_TABLE_COLUMN_PROCEDURE:
        case RENAME_VIEW_COLUMN_PROCEDURE:
        case DROP_TABLE_COLUMN_PROCEDURE:
        case DROP_VIEW_COLUMN_PROCEDURE:
        case DROP_TABLE_PROCEDURE:
        case DROP_VIEW_PROCEDURE:
        case DELETE_DEVICES_PROCEDURE:
        case ALTER_TABLE_COLUMN_DATATYPE_PROCEDURE:
          final AbstractAlterOrDropTableProcedure<?> alterTableProcedure =
              (AbstractAlterOrDropTableProcedure<?>) procedure;
          if (type == thisType && queryId.equals(alterTableProcedure.getQueryId())) {
            return new Pair<>(procedure, false);
          }
          // tableName == null indicates delete database procedure
          if (database.equals(alterTableProcedure.getDatabase())
              && (Objects.isNull(tableName)
                  || Objects.equals(tableName, alterTableProcedure.getTableName())
                  || Objects.nonNull(newName)
                      && Objects.equals(newName, alterTableProcedure.getTableName()))) {
            return new Pair<>(null, true);
          }
          break;
        case RENAME_TABLE_PROCEDURE:
        case RENAME_VIEW_PROCEDURE:
          final RenameTableProcedure renameTableProcedure = (RenameTableProcedure) procedure;
          if (type == thisType && queryId.equals(renameTableProcedure.getQueryId())) {
            return new Pair<>(procedure, false);
          }
          // tableName == null indicates delete database procedure
          if (database.equals(renameTableProcedure.getDatabase())
              && (Objects.isNull(tableName)
                  || Objects.equals(tableName, renameTableProcedure.getTableName())
                  || Objects.equals(tableName, renameTableProcedure.getNewName())
                  || Objects.nonNull(newName)
                      && (Objects.equals(newName, renameTableProcedure.getTableName())
                          || Objects.equals(newName, renameTableProcedure.getNewName())))) {
            return new Pair<>(null, true);
          }
          break;
        case DELETE_DATABASE_PROCEDURE:
          final DeleteDatabaseProcedure deleteDatabaseProcedure =
              (DeleteDatabaseProcedure) procedure;
          if (database.equals(deleteDatabaseProcedure.getDatabase())) {
            return new Pair<>(null, true);
          }
          break;
        default:
          break;
      }
    }
    return new Pair<>(null, false);
  }

  public boolean isExistUnfinishedProcedure(
      Class<? extends StateMachineProcedure<?, ?>> procedureClass) {
    if (procedureClass == null) {
      return false;
    }

    for (Procedure<ConfigNodeProcedureEnv> procedure : getExecutor().getProcedures().values()) {
      if (!procedure.isFinished() && procedureClass.isInstance(procedure)) {
        LOGGER.info(
            ManagerMessages.PROCEDURE_DETAILS_ARE,
            procedureClass.getSimpleName(),
            procedure.toStringDetails());
        return true;
      }
    }

    return false;
  }

  public Optional<DataPartitionTableIntegrityCheckProcedure>
      getUnfinishedDataPartitionTableIntegrityCheckProcedure() {
    for (Procedure<ConfigNodeProcedureEnv> procedure : getExecutor().getProcedures().values()) {
      if (!procedure.isFinished()
          && procedure instanceof DataPartitionTableIntegrityCheckProcedure) {
        return Optional.of((DataPartitionTableIntegrityCheckProcedure) procedure);
      }
    }

    return Optional.empty();
  }

  // ======================================================
  /*
     GET-SET Region
  */
  // ======================================================
  public IManager getConfigManager() {
    return configManager;
  }

  public ProcedureExecutor<ConfigNodeProcedureEnv> getExecutor() {
    return executor;
  }

  public void setExecutor(ProcedureExecutor<ConfigNodeProcedureEnv> executor) {
    this.executor = executor;
  }

  public ProcedureScheduler getScheduler() {
    return scheduler;
  }

  public void setScheduler(ProcedureScheduler scheduler) {
    this.scheduler = scheduler;
  }

  public IProcedureStore getStore() {
    return store;
  }

  public ConfigNodeProcedureEnv getEnv() {
    return env;
  }

  public void setEnv(ConfigNodeProcedureEnv env) {
    this.env = env;
  }

  public void addMetrics() {
    MetricService.getInstance().addMetricSet(this.procedureMetrics);
  }

  public void removeMetrics() {
    MetricService.getInstance().removeMetricSet(this.procedureMetrics);
  }

  public ProcedureMetrics getProcedureMetrics() {
    return procedureMetrics;
  }
}
