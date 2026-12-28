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

package org.apache.iotdb.confignode.manager.schema;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.table.ColumnInAlterException;
import org.apache.iotdb.commons.exception.table.ColumnInDeletionException;
import org.apache.iotdb.commons.exception.table.TableInDeletionException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.table.Audit;
import org.apache.iotdb.commons.schema.table.NonCommittableTsTable;
import org.apache.iotdb.commons.schema.table.PreDeleteTsTable;
import org.apache.iotdb.commons.schema.table.TableNodeStatus;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.confignode.client.async.CnToDnAsyncRequestType;
import org.apache.iotdb.confignode.client.async.CnToDnInternalServiceAsyncRequestManager;
import org.apache.iotdb.confignode.client.async.handlers.DataNodeAsyncRequestContext;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlan;
import org.apache.iotdb.confignode.consensus.request.read.database.CountDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.read.database.GetDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.read.table.DescTable4InformationSchemaPlan;
import org.apache.iotdb.confignode.consensus.request.read.table.DescTablePlan;
import org.apache.iotdb.confignode.consensus.request.read.table.FetchTablePlan;
import org.apache.iotdb.confignode.consensus.request.read.table.ShowTable4InformationSchemaPlan;
import org.apache.iotdb.confignode.consensus.request.read.table.ShowTablePlan;
import org.apache.iotdb.confignode.consensus.request.read.template.GetAllSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.read.template.GetAllTemplateSetInfoPlan;
import org.apache.iotdb.confignode.consensus.request.read.template.GetPathsSetTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.read.template.GetSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.read.template.GetTemplateSetInfoPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.AdjustMaxRegionGroupNumPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DatabaseSchemaPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DeleteDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetDataReplicationFactorPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetSchemaReplicationFactorPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTimePartitionIntervalPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeEnrichedPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.PreAlterColumnDataTypePlan;
import org.apache.iotdb.confignode.consensus.request.write.table.SetTableColumnCommentPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.SetTableCommentPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.view.SetViewCommentPlan;
import org.apache.iotdb.confignode.consensus.request.write.template.CreateSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.DropSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.ExtendSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.PreUnsetSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.RollbackPreUnsetSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.template.UnsetSchemaTemplatePlan;
import org.apache.iotdb.confignode.consensus.response.database.CountDatabaseResp;
import org.apache.iotdb.confignode.consensus.response.database.DatabaseSchemaResp;
import org.apache.iotdb.confignode.consensus.response.partition.PathInfoResp;
import org.apache.iotdb.confignode.consensus.response.table.DescTable4InformationSchemaResp;
import org.apache.iotdb.confignode.consensus.response.table.DescTableResp;
import org.apache.iotdb.confignode.consensus.response.table.FetchTableResp;
import org.apache.iotdb.confignode.consensus.response.table.ShowTable4InformationSchemaResp;
import org.apache.iotdb.confignode.consensus.response.table.ShowTableResp;
import org.apache.iotdb.confignode.consensus.response.template.AllTemplateSetInfoResp;
import org.apache.iotdb.confignode.consensus.response.template.TemplateInfoResp;
import org.apache.iotdb.confignode.consensus.response.template.TemplateSetInfoResp;
import org.apache.iotdb.confignode.exception.DatabaseNotExistsException;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.partition.PartitionMetrics;
import org.apache.iotdb.confignode.manager.partition.RegionGroupExtensionPolicy;
import org.apache.iotdb.confignode.persistence.schema.ClusterSchemaInfo;
import org.apache.iotdb.confignode.persistence.schema.ConfigSchemaStatistics;
import org.apache.iotdb.confignode.persistence.schema.mnode.impl.ConfigTableNode;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseInfo;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDescTable4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TDescTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TFetchTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTemplateResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDatabaseResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTable4InformationSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTableResp;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.schemaengine.template.TemplateInternalRPCUpdateType;
import org.apache.iotdb.db.schemaengine.template.TemplateInternalRPCUtil;
import org.apache.iotdb.db.schemaengine.template.alter.TemplateExtendInfo;
import org.apache.iotdb.db.utils.SchemaUtils;
import org.apache.iotdb.mpp.rpc.thrift.TUpdateTemplateReq;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/** The ClusterSchemaManager Manages cluster schemaengine read and write requests. */
public class ClusterSchemaManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClusterSchemaManager.class);

  private static final ConfigNodeConfig CONF = ConfigNodeDescriptor.getInstance().getConf();

  private final IManager configManager;
  private final ClusterSchemaInfo clusterSchemaInfo;
  private final ClusterSchemaQuotaStatistics schemaQuotaStatistics;
  private final ReentrantLock createDatabaseLock = new ReentrantLock();

  private static final String CONSENSUS_READ_ERROR =
      ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE;

  private static final String CONSENSUS_WRITE_ERROR =
      ConfigNodeMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE;

  public static boolean isNeedLastCacheEnabled(final TDatabaseSchema databaseSchema) {
    return !databaseSchema.isSetNeedLastCache() || databaseSchema.isNeedLastCache();
  }

  private static boolean needInvalidateLastCache(final TDatabaseSchema after) {
    return after.isSetNeedLastCache() && !after.isNeedLastCache();
  }

  public ClusterSchemaManager(
      final IManager configManager,
      final ClusterSchemaInfo clusterSchemaInfo,
      final ClusterSchemaQuotaStatistics schemaQuotaStatistics) {
    this.configManager = configManager;
    this.clusterSchemaInfo = clusterSchemaInfo;
    this.schemaQuotaStatistics = schemaQuotaStatistics;
  }

  // ======================================================
  // Consensus read/write interfaces
  // ======================================================

  /** Set Database */
  public TSStatus setDatabase(
      final DatabaseSchemaPlan databaseSchemaPlan, final boolean isGeneratedByPipe) {
    TSStatus result;

    final TDatabaseSchema schema = databaseSchemaPlan.getSchema();
    if (getPartitionManager().isDatabasePreDeleted(schema.getName())) {
      return RpcUtils.getStatus(
          TSStatusCode.METADATA_ERROR,
          String.format(
              ManagerMessages.MESSAGE_SOME_OTHER_TASK_IS_DELETING_DATABASE_ARG_7BDB2C0F,
              schema.getName()));
    }

    createDatabaseLock.lock();
    try {
      clusterSchemaInfo.isDatabaseNameValid(
          schema.getName(), schema.isSetIsTableModel() && schema.isIsTableModel());
      if (!schema.getName().equals(SchemaConstant.SYSTEM_DATABASE)
          && !schema.getName().equals(SchemaConstant.AUDIT_DATABASE)
          && !schema.getName().equals(Audit.TABLE_MODEL_AUDIT_DATABASE)) {
        clusterSchemaInfo.checkDatabaseLimit();
      }
      // Cache DatabaseSchema
      result =
          getConsensusManager()
              .write(
                  isGeneratedByPipe
                      ? new PipeEnrichedPlan(databaseSchemaPlan)
                      : databaseSchemaPlan);
      // set ttl
      if (schema.isSetTTL()) {
        result = configManager.getTTLManager().setTTL(databaseSchemaPlan, isGeneratedByPipe);
      }
      // Bind Database metrics
      PartitionMetrics.bindDatabaseRelatedMetricsWhenUpdate(
          MetricService.getInstance(),
          configManager,
          schema.getName(),
          schema.getDataReplicationFactor(),
          schema.getSchemaReplicationFactor());
      PartitionMetrics.bindDatabaseTableMetrics(
          MetricService.getInstance(),
          clusterSchemaInfo.getConfigSchemaStatistics(),
          schema.getName());
      // Adjust the maximum RegionGroup number of each Database
      adjustMaxRegionGroupNum();
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
    } catch (final MetadataException metadataException) {
      // Reject if Database already set
      result = new TSStatus(metadataException.getErrorCode());
      result.setMessage(metadataException.getMessage());
    } finally {
      createDatabaseLock.unlock();
    }

    return result;
  }

  /** Alter Database */
  public TSStatus alterDatabase(
      final DatabaseSchemaPlan databaseSchemaPlan, final boolean isGeneratedByPipe) {
    TSStatus result;
    final TDatabaseSchema databaseSchema = databaseSchemaPlan.getSchema();

    try {
      getDatabaseSchemaByName(databaseSchema.getName());
    } catch (final DatabaseNotExistsException e) {
      // Reject if Database doesn't exist
      result = new TSStatus(TSStatusCode.DATABASE_NOT_EXIST.getStatusCode());
      result.setMessage(
          ManagerMessages.MESSAGE_FAILED_ALTER_DATABASE_DATABASE_2734674F
              + databaseSchema.getName()
              + ManagerMessages.MESSAGE_DOESN_T_EXIST_EED8C92E);
      return result;
    }

    if (databaseSchema.isSetMaxSchemaRegionGroupNum()) {
      result =
          validateMaxRegionGroupNumOnAlter(
              databaseSchema.getName(),
              TConsensusGroupType.SchemaRegion,
              databaseSchema.getMaxSchemaRegionGroupNum());
      if (result.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return result;
      }
    }
    if (databaseSchema.isSetMaxDataRegionGroupNum()) {
      result =
          validateMaxRegionGroupNumOnAlter(
              databaseSchema.getName(),
              TConsensusGroupType.DataRegion,
              databaseSchema.getMaxDataRegionGroupNum());
      if (result.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return result;
      }
    }

    // Alter DatabaseSchema
    try {
      result =
          getConsensusManager()
              .write(
                  isGeneratedByPipe
                      ? new PipeEnrichedPlan(databaseSchemaPlan)
                      : databaseSchemaPlan);
      if (result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        if (needInvalidateLastCache(databaseSchema)) {
          invalidateLastCache(databaseSchema.getName());
        }
        PartitionMetrics.bindDatabaseReplicationFactorMetricsWhenUpdate(
            MetricService.getInstance(),
            databaseSchemaPlan.getSchema().getName(),
            databaseSchemaPlan.getSchema().getDataReplicationFactor(),
            databaseSchemaPlan.getSchema().getSchemaReplicationFactor());
      }
      return result;
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  /** Delete DatabaseSchema. */
  public TSStatus deleteDatabase(
      final DeleteDatabasePlan deleteDatabasePlan, final boolean isGeneratedByPipe) {
    TSStatus result;
    try {
      result =
          getConsensusManager()
              .write(
                  isGeneratedByPipe
                      ? new PipeEnrichedPlan(deleteDatabasePlan)
                      : deleteDatabasePlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
    }
    if (result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      adjustMaxRegionGroupNum();
    }
    return result;
  }

  /**
   * Count Databases by specified path pattern. Notice: including pre-deleted Database.
   *
   * <p>Notice: Only invoke this interface in ConfigManager
   *
   * @return CountDatabaseResp
   */
  public CountDatabaseResp countMatchedDatabases(final CountDatabasePlan countDatabasePlan) {
    try {
      return (CountDatabaseResp) getConsensusManager().read(countDatabasePlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      final CountDatabaseResp response = new CountDatabaseResp();
      response.setStatus(res);
      return response;
    }
  }

  /**
   * Get DatabaseSchemas by specified path pattern. Notice: including pre-deleted Database
   *
   * <p>Notice: Only invoke this interface in ConfigManager
   *
   * @return DatabaseSchemaResp
   */
  public DatabaseSchemaResp getMatchedDatabaseSchema(GetDatabasePlan getDatabasePlan) {
    DatabaseSchemaResp resp;
    try {
      resp = (DatabaseSchemaResp) getConsensusManager().read(getDatabasePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      resp = new DatabaseSchemaResp();
      resp.setStatus(res);
    }
    List<String> preDeletedDatabaseList = new ArrayList<>();
    for (String database : resp.getSchemaMap().keySet()) {
      if (getPartitionManager().isDatabasePreDeleted(database)) {
        preDeletedDatabaseList.add(database);
      }
    }
    for (String preDeletedDatabase : preDeletedDatabaseList) {
      resp.getSchemaMap().remove(preDeletedDatabase);
    }
    return resp;
  }

  /** Only used in cluster tool show Databases. */
  public TShowDatabaseResp showDatabase(final GetDatabasePlan getDatabasePlan) {
    DatabaseSchemaResp databaseSchemaResp;
    try {
      databaseSchemaResp = (DatabaseSchemaResp) getConsensusManager().read(getDatabasePlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      databaseSchemaResp = new DatabaseSchemaResp();
      databaseSchemaResp.setStatus(res);
    }
    if (databaseSchemaResp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // Return immediately if some Database doesn't exist
      return new TShowDatabaseResp().setStatus(databaseSchemaResp.getStatus());
    }

    final Map<String, TDatabaseInfo> infoMap = new ConcurrentHashMap<>();
    for (final TDatabaseSchema databaseSchema : databaseSchemaResp.getSchemaMap().values()) {
      final String database = databaseSchema.getName();
      final TDatabaseInfo databaseInfo = new TDatabaseInfo();
      databaseInfo.setName(database);

      databaseInfo.setTTL(databaseSchema.isSetTTL() ? databaseSchema.getTTL() : Long.MAX_VALUE);
      databaseInfo.setSchemaReplicationFactor(databaseSchema.getSchemaReplicationFactor());
      databaseInfo.setDataReplicationFactor(databaseSchema.getDataReplicationFactor());
      databaseInfo.setTimePartitionOrigin(databaseSchema.getTimePartitionOrigin());
      databaseInfo.setTimePartitionInterval(databaseSchema.getTimePartitionInterval());
      databaseInfo.setNeedLastCache(isNeedLastCacheEnabled(databaseSchema));
      databaseInfo.setMaxSchemaRegionNum(
          getMaxRegionGroupNum(database, TConsensusGroupType.SchemaRegion));
      databaseInfo.setMaxDataRegionNum(
          getMaxRegionGroupNum(database, TConsensusGroupType.DataRegion));

      try {
        databaseInfo.setSchemaRegionNum(
            getPartitionManager().getRegionGroupCount(database, TConsensusGroupType.SchemaRegion));
        databaseInfo.setDataRegionNum(
            getPartitionManager().getRegionGroupCount(database, TConsensusGroupType.DataRegion));
      } catch (final DatabaseNotExistsException e) {
        // Skip pre-deleted Database
        LOGGER.warn(
            ManagerMessages.THE_DATABASE_DOESN_T_EXIST_MAYBE_IT_HAS_BEEN_PRE,
            databaseSchema.getName());
        continue;
      }

      infoMap.put(database, databaseInfo);
    }

    return new TShowDatabaseResp()
        .setDatabaseInfoMap(infoMap)
        .setStatus(StatusUtils.OK)
        .setCanSetMaxSchemaRegionGroupNum(
            CONF.getSchemaRegionGroupExtensionPolicy() == RegionGroupExtensionPolicy.CUSTOM)
        .setCanSetMaxDataRegionGroupNum(
            CONF.getDataRegionGroupExtensionPolicy() == RegionGroupExtensionPolicy.CUSTOM);
  }

  public Map<String, Long> getTTLInfoForUpgrading() {
    final List<String> databases = getDatabaseNames(false);
    final Map<String, Long> infoMap = new ConcurrentHashMap<>();
    for (final String database : databases) {
      try {
        final TDatabaseSchema databaseSchema = getDatabaseSchemaByName(database);
        final long ttl = databaseSchema.isSetTTL() ? databaseSchema.getTTL() : -1;
        if (ttl < 0 || ttl == Long.MAX_VALUE) {
          continue;
        }
        infoMap.put(database, ttl);
      } catch (final DatabaseNotExistsException e) {
        LOGGER.warn(ManagerMessages.DATABASE_DOESN_T_EXIST, databases, e);
      }
    }
    return infoMap;
  }

  public TSStatus setSchemaReplicationFactor(
      SetSchemaReplicationFactorPlan setSchemaReplicationFactorPlan) {
    // TODO: Inform DataNodes
    try {
      return getConsensusManager().write(setSchemaReplicationFactorPlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public TSStatus setDataReplicationFactor(
      SetDataReplicationFactorPlan setDataReplicationFactorPlan) {
    // TODO: Inform DataNodes
    try {
      return getConsensusManager().write(setDataReplicationFactorPlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public TSStatus setTimePartitionInterval(
      SetTimePartitionIntervalPlan setTimePartitionIntervalPlan) {
    // TODO: Inform DataNodes
    try {
      return getConsensusManager().write(setTimePartitionIntervalPlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  /**
   * Only leader use this interface. Adjust the maxSchemaRegionGroupNum and maxDataRegionGroupNum of
   * each Database based on existing cluster resources
   */
  public synchronized void adjustMaxRegionGroupNum() {
    final boolean isAdjustSchemaRegionGroupNum =
        !CONF.getSchemaRegionGroupExtensionPolicy().equals(RegionGroupExtensionPolicy.CUSTOM);
    final boolean isAdjustDataRegionGroupNum =
        !CONF.getDataRegionGroupExtensionPolicy().equals(RegionGroupExtensionPolicy.CUSTOM);
    if (!isAdjustSchemaRegionGroupNum && !isAdjustDataRegionGroupNum) {
      return;
    }

    // Get all DatabaseSchemas
    final Map<String, TDatabaseSchema> databaseSchemaMap =
        getMatchedDatabaseSchemasByName(getDatabaseNames(null), null);
    if (databaseSchemaMap.isEmpty()) {
      // Skip when there are no Databases
      return;
    }

    final int dataNodeNum = getNodeManager().getRegisteredDataNodeCount();
    final int totalCpuCoreNum = getNodeManager().getDataNodeCpuCoreCount();
    int databaseNum = databaseSchemaMap.size();

    for (final TDatabaseSchema databaseSchema : databaseSchemaMap.values()) {
      if (!isDatabaseExist(databaseSchema.getName())
          || databaseSchema.getName().equals(SchemaConstant.SYSTEM_DATABASE)
          || databaseSchema.getName().equals(SchemaConstant.AUDIT_DATABASE)
          || databaseSchema.getName().equals(Audit.TABLE_MODEL_AUDIT_DATABASE)) {
        // filter the pre deleted database and the system database
        databaseNum--;
      }
    }

    final AdjustMaxRegionGroupNumPlan adjustMaxRegionGroupNumPlan =
        new AdjustMaxRegionGroupNumPlan();
    for (final TDatabaseSchema databaseSchema : databaseSchemaMap.values()) {
      if (databaseSchema.getName().equals(SchemaConstant.SYSTEM_DATABASE)
          || databaseSchema.getName().equals(SchemaConstant.AUDIT_DATABASE)
          || databaseSchema.getName().equals(Audit.TABLE_MODEL_AUDIT_DATABASE)) {
        // filter the system database
        continue;
      }

      int maxSchemaRegionGroupNum = databaseSchema.getMaxSchemaRegionGroupNum();
      if (isAdjustSchemaRegionGroupNum) {
        try {
          maxSchemaRegionGroupNum =
              adjustRegionGroupNum(
                  TConsensusGroupType.SchemaRegion,
                  databaseSchema,
                  dataNodeNum,
                  databaseNum,
                  totalCpuCoreNum);
        } catch (final DatabaseNotExistsException e) {
          // ignore the pre deleted database
          continue;
        }
      }

      int maxDataRegionGroupNum = databaseSchema.getMaxDataRegionGroupNum();
      if (isAdjustDataRegionGroupNum) {
        try {
          maxDataRegionGroupNum =
              adjustRegionGroupNum(
                  TConsensusGroupType.DataRegion,
                  databaseSchema,
                  dataNodeNum,
                  databaseNum,
                  totalCpuCoreNum);
        } catch (final DatabaseNotExistsException e) {
          // ignore the pre deleted database
          continue;
        }
      }

      adjustMaxRegionGroupNumPlan.putEntry(
          databaseSchema.getName(), new Pair<>(maxSchemaRegionGroupNum, maxDataRegionGroupNum));
    }
    try {
      getConsensusManager().write(adjustMaxRegionGroupNumPlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
    }
  }

  public static int calcMaxRegionGroupNum(
      int minRegionGroupNum,
      double resourceWeight,
      int resource,
      int databaseNum,
      int replicationFactor,
      int allocatedRegionGroupCount) {
    return Math.max(
        // The maxRegionGroupNum should be great or equal to the minRegionGroupNum
        minRegionGroupNum,
        Math.max(
            (int)
                // Use Math.ceil here to ensure that the maxRegionGroupNum
                // will be increased as long as the number of cluster DataNodes is increased
                Math.ceil(
                    // The maxRegionGroupNum of the current Database is expected to be:
                    // (resourceWeight * resource) / (createdDatabaseNum * replicationFactor)
                    resourceWeight * resource / (databaseNum * replicationFactor)),
            // The maxRegionGroupNum should be great or equal to the allocatedRegionGroupCount
            allocatedRegionGroupCount));
  }

  /**
   * Adjust the max quota of schema or data region group. The specific implementations are as
   * follows: 1.Adjust maxSchemaGroupNum or maxDataRegionGroupNum for each Database. 2.All Databases
   * share the DataNodes equally. 3.The allocated SchemaGroups or DataRegionGroups will not be
   * shrunk.
   */
  public int adjustRegionGroupNum(
      TConsensusGroupType consensusGroupType,
      TDatabaseSchema databaseSchema,
      int dataNodeNum,
      int databaseNum,
      int totalCpuCoreNum)
      throws DatabaseNotExistsException {
    final int allocatedRegionGroupCount =
        getPartitionManager().getRegionGroupCount(databaseSchema.getName(), consensusGroupType);

    int maxRegionGroupNum =
        calcMaxRegionGroupNum(
            (consensusGroupType == TConsensusGroupType.SchemaRegion)
                ? databaseSchema.getMinSchemaRegionGroupNum()
                : databaseSchema.getMinDataRegionGroupNum(),
            (consensusGroupType == TConsensusGroupType.SchemaRegion)
                ? CONF.getSchemaRegionPerDataNode()
                : (CONF.getDataRegionPerDataNode() == 0
                    ? CONF.getDataRegionPerDataNodeProportion()
                    : CONF.getDataRegionPerDataNode()),
            (consensusGroupType == TConsensusGroupType.SchemaRegion)
                ? dataNodeNum
                : (CONF.getDataRegionPerDataNode() == 0 ? totalCpuCoreNum : dataNodeNum),
            databaseNum,
            (consensusGroupType == TConsensusGroupType.SchemaRegion)
                ? databaseSchema.getSchemaReplicationFactor()
                : databaseSchema.getDataReplicationFactor(),
            allocatedRegionGroupCount);
    LOGGER.info(
        (consensusGroupType == TConsensusGroupType.SchemaRegion)
            ? ConfigNodeMessages.ADJUSTREGIONGROUPNUM_THE_MAXIMUM_NUMBER_OF_SCHEMAREGIONGROUPS_FOR
            : ConfigNodeMessages.ADJUSTREGIONGROUPNUM_THE_MAXIMUM_NUMBER_OF_DATAREGIONGROUPS_FOR,
        databaseSchema.getName(),
        maxRegionGroupNum);

    return maxRegionGroupNum;
  }

  // ======================================================
  // Leader scheduling interfaces
  // ======================================================

  /**
   * Check if the specified Database exists
   *
   * @param database The specified Database
   * @return True if the DatabaseSchema exists and the Database is not pre-deleted
   */
  public boolean isDatabaseExist(final String database) {
    return getPartitionManager().isDatabaseExist(database);
  }

  /**
   * Only leader use this interface. Get all the databases' names under the specific model. For some
   * common services on configNode, the input shall be {@code null} to extract the databases from
   * both models.
   *
   * @param isTableModel {@link Boolean#TRUE} is only extract table model database, {@link
   *     Boolean#FALSE} is only extract tree model database, {@code null} is extract both.
   * @return List{@literal <}DatabaseName{@literal >}, all Databases' name
   */
  public List<String> getDatabaseNames(final Boolean isTableModel) {
    return clusterSchemaInfo.getDatabaseNames(isTableModel).stream()
        .filter(this::isDatabaseExist)
        .collect(Collectors.toList());
  }

  public ConfigSchemaStatistics getConfigSchemaStatistics() {
    return clusterSchemaInfo.getConfigSchemaStatistics();
  }

  /**
   * Only leader use this interface. Get the specified Database's schemaengine
   *
   * @param database DatabaseName
   * @return The specific DatabaseSchema
   * @throws DatabaseNotExistsException When the specific Database doesn't exist
   */
  public TDatabaseSchema getDatabaseSchemaByName(final String database)
      throws DatabaseNotExistsException {
    if (!isDatabaseExist(database)) {
      throw new DatabaseNotExistsException(database);
    }
    return clusterSchemaInfo.getMatchedDatabaseSchemaByName(database);
  }

  /**
   * Only leader use this interface.
   *
   * @return The DatabaseName of the specified Device. Empty String if not exists.
   */
  public String getDatabaseNameByDevice(final IDeviceID deviceID) {
    final List<String> databases = getDatabaseNames(null);
    for (final String database : databases) {
      if (PathUtils.isStartWith(deviceID, database)) {
        return database;
      }
    }
    return "";
  }

  /**
   * Only leader use this interface. Get the specified Databases' schemaengine
   *
   * @param rawPathList List<DatabaseName>
   * @return the matched DatabaseSchemas
   */
  public Map<String, TDatabaseSchema> getMatchedDatabaseSchemasByName(
      final List<String> rawPathList, final Boolean isTableModel) {
    final Map<String, TDatabaseSchema> result = new ConcurrentHashMap<>();
    clusterSchemaInfo
        .getMatchedDatabaseSchemasByName(rawPathList, isTableModel)
        .forEach(
            (database, databaseSchema) -> {
              if (isDatabaseExist(databaseSchema.getName())) {
                result.put(database, databaseSchema);
              }
            });
    return result;
  }

  /**
   * Only leader use this interface. Get the specified Databases' schemaengine
   *
   * @param prefix prefix full path
   * @return the matched DatabaseSchemas
   */
  public Map<String, TDatabaseSchema> getMatchedDatabaseSchemasByPrefix(PartialPath prefix) {
    Map<String, TDatabaseSchema> result = new ConcurrentHashMap<>();
    clusterSchemaInfo
        .getMatchedDatabaseSchemasByPrefix(prefix)
        .forEach(
            (database, databaseSchema) -> {
              if (isDatabaseExist(database)) {
                result.put(database, databaseSchema);
              }
            });
    return result;
  }

  /**
   * Only leader use this interface. Get the replication factor of specified Database
   *
   * @param database DatabaseName
   * @param consensusGroupType SchemaRegion or DataRegion
   * @return SchemaReplicationFactor or DataReplicationFactor
   * @throws DatabaseNotExistsException When the specific Database doesn't exist
   */
  public int getReplicationFactor(String database, TConsensusGroupType consensusGroupType)
      throws DatabaseNotExistsException {
    TDatabaseSchema databaseSchema = getDatabaseSchemaByName(database);
    return TConsensusGroupType.SchemaRegion.equals(consensusGroupType)
        ? databaseSchema.getSchemaReplicationFactor()
        : databaseSchema.getDataReplicationFactor();
  }

  /**
   * Only leader use this interface. Get the maxRegionGroupNum of specified Database.
   *
   * @param database DatabaseName
   * @param consensusGroupType SchemaRegion or DataRegion
   * @return minSchemaRegionGroupNum or minDataRegionGroupNum
   */
  public int getMinRegionGroupNum(String database, TConsensusGroupType consensusGroupType) {
    return clusterSchemaInfo.getMinRegionGroupNum(database, consensusGroupType);
  }

  /**
   * Only leader use this interface. Get the maxRegionGroupNum of specified Database.
   *
   * @param database DatabaseName
   * @param consensusGroupType SchemaRegion or DataRegion
   * @return maxSchemaRegionGroupNum or maxDataRegionGroupNum
   */
  public int getMaxRegionGroupNum(String database, TConsensusGroupType consensusGroupType) {
    return clusterSchemaInfo.getMaxRegionGroupNum(database, consensusGroupType);
  }

  /**
   * create schemaengine template
   *
   * @param createSchemaTemplatePlan CreateSchemaTemplatePlan
   * @return TSStatus
   */
  public TSStatus createTemplate(CreateSchemaTemplatePlan createSchemaTemplatePlan) {
    try {
      return getConsensusManager().write(createSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return res;
    }
  }

  /**
   * show schemaengine template
   *
   * @return TGetAllTemplatesResp
   */
  public TGetAllTemplatesResp getAllTemplates() {
    GetAllSchemaTemplatePlan getAllSchemaTemplatePlan = new GetAllSchemaTemplatePlan();
    TemplateInfoResp templateResp;
    try {
      templateResp = (TemplateInfoResp) getConsensusManager().read(getAllSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      templateResp = new TemplateInfoResp();
      templateResp.setStatus(res);
    }
    TGetAllTemplatesResp resp = new TGetAllTemplatesResp();
    resp.setStatus(templateResp.getStatus());
    if (resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && templateResp.getTemplateList() != null) {
      List<ByteBuffer> list = new ArrayList<>();
      templateResp.getTemplateList().forEach(template -> list.add(template.serialize()));
      resp.setTemplateList(list);
    }
    return resp;
  }

  /** show nodes in schemaengine template */
  public TGetTemplateResp getTemplate(String req) {
    GetSchemaTemplatePlan getSchemaTemplatePlan = new GetSchemaTemplatePlan(req);
    TemplateInfoResp templateResp;
    try {
      templateResp = (TemplateInfoResp) getConsensusManager().read(getSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      templateResp = new TemplateInfoResp();
      templateResp.setStatus(res);
    }
    TGetTemplateResp resp = new TGetTemplateResp();
    if (templateResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && templateResp.getTemplateList() != null
        && !templateResp.getTemplateList().isEmpty()) {
      ByteBuffer byteBuffer = templateResp.getTemplateList().get(0).serialize();
      resp.setTemplate(byteBuffer);
    }
    resp.setStatus(templateResp.getStatus());
    return resp;
  }

  /** Get template by id. Only leader uses this interface. */
  public Template getTemplate(int id) throws MetadataException {
    return clusterSchemaInfo.getTemplate(id);
  }

  /** show path set template xx */
  public TGetPathsSetTemplatesResp getPathsSetTemplate(String templateName, PathPatternTree scope) {
    GetPathsSetTemplatePlan getPathsSetTemplatePlan =
        new GetPathsSetTemplatePlan(templateName, scope);
    PathInfoResp pathInfoResp;
    try {
      pathInfoResp = (PathInfoResp) getConsensusManager().read(getPathsSetTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      pathInfoResp = new PathInfoResp();
      pathInfoResp.setStatus(res);
    }
    if (pathInfoResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      TGetPathsSetTemplatesResp resp = new TGetPathsSetTemplatesResp();
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      resp.setPathList(pathInfoResp.getPathList());
      return resp;
    } else {
      return new TGetPathsSetTemplatesResp(pathInfoResp.getStatus());
    }
  }

  public static TSStatus enrichDatabaseSchemaWithDefaultProperties(
      final TDatabaseSchema databaseSchema) {
    TSStatus errorResp = null;
    final boolean isSystemDatabase =
        databaseSchema.getName().equals(SchemaConstant.SYSTEM_DATABASE);
    final boolean isAuditDatabase =
        databaseSchema.getName().equals(SchemaConstant.AUDIT_DATABASE)
            || databaseSchema.getName().equals(Audit.TABLE_MODEL_AUDIT_DATABASE);

    if (databaseSchema.getTTL() < 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ProcedureMessages.FAILED_TO_CREATE_DATABASE_THE_TTL_SHOULD_BE_NON_NEGATIVE);
    }

    if (!databaseSchema.isSetSchemaReplicationFactor()) {
      databaseSchema.setSchemaReplicationFactor(
          ConfigNodeDescriptor.getInstance().getConf().getSchemaReplicationFactor());
    } else if (databaseSchema.getSchemaReplicationFactor() <= 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ManagerMessages
                      .MESSAGE_FAILED_CREATE_DATABASE_SCHEMAREPLICATIONFACTOR_SHOULD_POSITIVE_8847F33C);
    }

    if (!databaseSchema.isSetDataReplicationFactor()) {
      databaseSchema.setDataReplicationFactor(
          ConfigNodeDescriptor.getInstance().getConf().getDataReplicationFactor());
    } else if (databaseSchema.getDataReplicationFactor() <= 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ManagerMessages
                      .MESSAGE_FAILED_CREATE_DATABASE_DATAREPLICATIONFACTOR_SHOULD_POSITIVE_C2565B7E);
    }

    if (!databaseSchema.isSetTimePartitionOrigin()) {
      databaseSchema.setTimePartitionOrigin(
          CommonDescriptor.getInstance().getConfig().getTimePartitionOrigin());
    } else if (databaseSchema.getTimePartitionOrigin() < 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ManagerMessages
                      .MESSAGE_FAILED_CREATE_DATABASE_TIMEPARTITIONORIGIN_SHOULD_NON_NEGATIVE_BD0595C9);
    }

    if (!databaseSchema.isSetTimePartitionInterval()) {
      databaseSchema.setTimePartitionInterval(
          CommonDescriptor.getInstance().getConfig().getTimePartitionInterval());
    } else if (databaseSchema.getTimePartitionInterval() <= 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ManagerMessages
                      .MESSAGE_FAILED_CREATE_DATABASE_TIMEPARTITIONINTERVAL_SHOULD_POSITIVE_BB1B473F);
    }

    if (!databaseSchema.isSetNeedLastCache()) {
      databaseSchema.setNeedLastCache(true);
    }

    if (isSystemDatabase || isAuditDatabase) {
      databaseSchema.setMinSchemaRegionGroupNum(1);
    } else if (!databaseSchema.isSetMinSchemaRegionGroupNum()) {
      databaseSchema.setMinSchemaRegionGroupNum(
          ConfigNodeDescriptor.getInstance().getConf().getDefaultSchemaRegionGroupNumPerDatabase());
    } else if (databaseSchema.getMinSchemaRegionGroupNum() <= 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ManagerMessages
                      .MESSAGE_FAILED_CREATE_DATABASE_SCHEMAREGIONGROUPNUM_SHOULD_POSITIVE_8396A2AB);
    }

    if (isSystemDatabase || isAuditDatabase) {
      databaseSchema.setMinDataRegionGroupNum(1);
    } else if (!databaseSchema.isSetMinDataRegionGroupNum()) {
      databaseSchema.setMinDataRegionGroupNum(
          ConfigNodeDescriptor.getInstance().getConf().getDefaultDataRegionGroupNumPerDatabase());
    } else if (databaseSchema.getMinDataRegionGroupNum() <= 0) {
      errorResp =
          new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
              .setMessage(
                  ProcedureMessages
                      .FAILED_TO_CREATE_DATABASE_THE_DATAREGIONGROUPNUM_SHOULD_BE_POSITIVE);
    }

    if (!isErrorStatus(errorResp) && databaseSchema.isSetMaxSchemaRegionGroupNum()) {
      errorResp =
          validateMaxRegionGroupNumOnCreation(databaseSchema, TConsensusGroupType.SchemaRegion);
    }
    if (!isErrorStatus(errorResp) && databaseSchema.isSetMaxDataRegionGroupNum()) {
      errorResp =
          validateMaxRegionGroupNumOnCreation(databaseSchema, TConsensusGroupType.DataRegion);
    }

    if (isErrorStatus(errorResp)) {
      LOGGER.warn(ConfigNodeMessages.EXECUTE_SETDATABASE_WITH_RESULT, databaseSchema, errorResp);
      return errorResp;
    }

    if (!databaseSchema.isSetMaxSchemaRegionGroupNum()) {
      databaseSchema.setMaxSchemaRegionGroupNum(databaseSchema.getMinSchemaRegionGroupNum());
    }
    if (!databaseSchema.isSetMaxDataRegionGroupNum()) {
      databaseSchema.setMaxDataRegionGroupNum(databaseSchema.getMinDataRegionGroupNum());
    }

    return StatusUtils.OK;
  }

  private static boolean isErrorStatus(final TSStatus status) {
    return status != null && status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode();
  }

  private static TSStatus validateMaxRegionGroupNumOnCreation(
      final TDatabaseSchema databaseSchema, final TConsensusGroupType consensusGroupType) {
    return validateMaxRegionGroupNum(
        consensusGroupType,
        TConsensusGroupType.SchemaRegion.equals(consensusGroupType)
            ? databaseSchema.getMaxSchemaRegionGroupNum()
            : databaseSchema.getMaxDataRegionGroupNum(),
        true);
  }

  private static TSStatus validateMaxRegionGroupNum(
      final TConsensusGroupType consensusGroupType,
      final int maxRegionGroupNum,
      final boolean isCreate) {
    final boolean isSchemaRegion = TConsensusGroupType.SchemaRegion.equals(consensusGroupType);
    final RegionGroupExtensionPolicy policy =
        isSchemaRegion
            ? CONF.getSchemaRegionGroupExtensionPolicy()
            : CONF.getDataRegionGroupExtensionPolicy();
    final String configKey =
        isSchemaRegion ? "max_schema_region_group_num" : "max_data_region_group_num";
    final String fieldName = isSchemaRegion ? "MaxSchemaRegionGroupNum" : "MaxDataRegionGroupNum";

    if (!policy.equals(RegionGroupExtensionPolicy.CUSTOM)) {
      return new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ManagerMessages
                      .MESSAGE_FAILED_TO_ARG_DATABASE_THE_ARG_CAN_ONLY_BE_SET_WHEN_ARG_REGION_GROUP_EXTENSION_POLICY_IS_CUSTOM_F90B15BA,
                  isCreate
                      ? ManagerMessages.MESSAGE_CREATE_76EA0BEB
                      : ManagerMessages.MESSAGE_ALTER_5667DA2F,
                  configKey,
                  isSchemaRegion ? "schema" : "data"));
    }

    final int defaultRegionGroupNum =
        isSchemaRegion
            ? CONF.getDefaultSchemaRegionGroupNumPerDatabase()
            : CONF.getDefaultDataRegionGroupNumPerDatabase();
    if (maxRegionGroupNum < defaultRegionGroupNum) {
      return new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ManagerMessages
                      .MESSAGE_ARG_SHOULD_BE_GREATER_THAN_OR_EQUAL_TO_DEFAULT_ARGREGIONGROUPNUM_ARG_4C00E92C,
                  fieldName,
                  isSchemaRegion ? "Schema" : "Data",
                  defaultRegionGroupNum));
    }

    return StatusUtils.OK;
  }

  private TSStatus validateMaxRegionGroupNumOnAlter(
      final String database,
      final TConsensusGroupType consensusGroupType,
      final int maxRegionGroupNum) {
    TSStatus status = validateMaxRegionGroupNum(consensusGroupType, maxRegionGroupNum, false);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }

    final boolean isSchemaRegion = TConsensusGroupType.SchemaRegion.equals(consensusGroupType);
    final String fieldName = isSchemaRegion ? "MaxSchemaRegionGroupNum" : "MaxDataRegionGroupNum";

    final int minRegionGroupNum = getMinRegionGroupNum(database, consensusGroupType);
    if (maxRegionGroupNum < minRegionGroupNum) {
      return new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ManagerMessages
                      .MESSAGE_ARG_SHOULD_BE_GREATER_THAN_OR_EQUAL_TO_CURRENT_MIN_ARG_REGIONGROUPNUM_ARG_B81D93DF,
                  fieldName,
                  isSchemaRegion ? "Schema" : "Data",
                  minRegionGroupNum));
    }

    final int currentMaxRegionGroupNum = getMaxRegionGroupNum(database, consensusGroupType);
    if (maxRegionGroupNum < currentMaxRegionGroupNum) {
      return new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ManagerMessages
                      .MESSAGE_ARG_SHOULD_BE_GREATER_THAN_OR_EQUAL_TO_CURRENT_MAX_ARG_REGIONGROUPNUM_ARG_3D170323,
                  fieldName,
                  isSchemaRegion ? "Schema" : "Data",
                  currentMaxRegionGroupNum));
    }

    final int allocatedRegionGroupCount;
    try {
      allocatedRegionGroupCount =
          getPartitionManager().getRegionGroupCount(database, consensusGroupType);
    } catch (final DatabaseNotExistsException e) {
      return new TSStatus(TSStatusCode.DATABASE_NOT_EXIST.getStatusCode())
          .setMessage(e.getMessage());
    }
    if (maxRegionGroupNum < allocatedRegionGroupCount) {
      return new TSStatus(TSStatusCode.DATABASE_CONFIG_ERROR.getStatusCode())
          .setMessage(
              String.format(
                  ManagerMessages
                      .MESSAGE_ARG_SHOULD_BE_GREATER_THAN_OR_EQUAL_TO_ALLOCATED_ARG_REGIONGROUPNUM_ARG_994394A1,
                  fieldName,
                  isSchemaRegion ? "Schema" : "Data",
                  allocatedRegionGroupCount));
    }

    return StatusUtils.OK;
  }

  /**
   * get all template set and pre-set info to sync to a registering dataNodes, the pre unset
   * template info won't be taken
   */
  public byte[] getAllTemplateSetInfo() {
    try {
      AllTemplateSetInfoResp resp =
          (AllTemplateSetInfoResp) getConsensusManager().read(new GetAllTemplateSetInfoPlan());
      return resp.getTemplateInfo();
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      return new byte[0];
    }
  }

  public TemplateSetInfoResp getTemplateSetInfo(List<PartialPath> patternList) {
    try {
      return (TemplateSetInfoResp)
          getConsensusManager().read(new GetTemplateSetInfoPlan(patternList));
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      TemplateSetInfoResp response = new TemplateSetInfoResp();
      response.setStatus(res);
      return response;
    }
  }

  public Pair<TSStatus, Template> checkIsTemplateSetOnPath(String templateName, String path) {
    GetSchemaTemplatePlan getSchemaTemplatePlan = new GetSchemaTemplatePlan(templateName);
    TemplateInfoResp templateResp;
    try {
      templateResp = (TemplateInfoResp) getConsensusManager().read(getSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      templateResp = new TemplateInfoResp();
      templateResp.setStatus(res);
    }
    if (templateResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      if (templateResp.getTemplateList() == null || templateResp.getTemplateList().isEmpty()) {
        return new Pair<>(
            RpcUtils.getStatus(
                TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode(),
                String.format(
                    ManagerMessages.MESSAGE_UNDEFINED_TEMPLATE_NAME_ARG_35357209, templateName)),
            null);
      }
    } else {
      return new Pair<>(templateResp.getStatus(), null);
    }

    GetPathsSetTemplatePlan getPathsSetTemplatePlan =
        new GetPathsSetTemplatePlan(templateName, SchemaConstant.ALL_MATCH_SCOPE);
    PathInfoResp pathInfoResp;
    try {
      pathInfoResp = (PathInfoResp) getConsensusManager().read(getPathsSetTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      pathInfoResp = new PathInfoResp();
      pathInfoResp.setStatus(res);
    }
    if (pathInfoResp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      List<String> templateSetPathList = pathInfoResp.getPathList();
      if (templateSetPathList == null
          || templateSetPathList.isEmpty()
          || !pathInfoResp.getPathList().contains(path)) {
        return new Pair<>(
            RpcUtils.getStatus(
                TSStatusCode.TEMPLATE_NOT_SET.getStatusCode(),
                String.format(ManagerMessages.MESSAGE_NO_TEMPLATE_ON_ARG_C7AA69D1, path)),
            null);
      } else {
        return new Pair<>(templateResp.getStatus(), templateResp.getTemplateList().get(0));
      }
    } else {
      return new Pair<>(pathInfoResp.getStatus(), null);
    }
  }

  public TSStatus preUnsetSchemaTemplate(int templateId, PartialPath path) {
    try {
      return getConsensusManager().write(new PreUnsetSchemaTemplatePlan(templateId, path));
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public TSStatus rollbackPreUnsetSchemaTemplate(int templateId, PartialPath path) {
    try {
      return getConsensusManager().write(new RollbackPreUnsetSchemaTemplatePlan(templateId, path));
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public TSStatus unsetSchemaTemplateInBlackList(
      int templateId, PartialPath path, boolean isGeneratedByPipe) {
    try {
      return getConsensusManager()
          .write(
              isGeneratedByPipe
                  ? new PipeEnrichedPlan(new UnsetSchemaTemplatePlan(templateId, path))
                  : new UnsetSchemaTemplatePlan(templateId, path));
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public synchronized TSStatus dropSchemaTemplate(String templateName) {
    // check template existence
    GetSchemaTemplatePlan getSchemaTemplatePlan = new GetSchemaTemplatePlan(templateName);
    TemplateInfoResp templateInfoResp;
    try {
      templateInfoResp = (TemplateInfoResp) getConsensusManager().read(getSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      templateInfoResp = new TemplateInfoResp();
      templateInfoResp.setStatus(res);
    }
    if (templateInfoResp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      if (templateInfoResp.getStatus().getCode() == TSStatusCode.METADATA_ERROR.getStatusCode()
          && Objects.equals(
              templateInfoResp.getStatus().getMessage(),
              String.format(ConfigNodeMessages.TEMPLATE_DOES_NOT_EXIST, templateName))) {
        return RpcUtils.getStatus(
            TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode(),
            String.format(
                ManagerMessages.MESSAGE_UNDEFINED_TEMPLATE_NAME_ARG_35357209, templateName));
      }
      return templateInfoResp.getStatus();
    } else if (templateInfoResp.getTemplateList() == null
        || templateInfoResp.getTemplateList().isEmpty()) {
      return RpcUtils.getStatus(
          TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode(),
          String.format(
              ManagerMessages.MESSAGE_UNDEFINED_TEMPLATE_NAME_ARG_35357209, templateName));
    }

    // check is template set on some path, block all template set operation
    GetPathsSetTemplatePlan getPathsSetTemplatePlan =
        new GetPathsSetTemplatePlan(templateName, SchemaConstant.ALL_MATCH_SCOPE);
    PathInfoResp pathInfoResp;
    try {
      pathInfoResp = (PathInfoResp) getConsensusManager().read(getPathsSetTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_READ_ERROR, e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      pathInfoResp = new PathInfoResp();
      pathInfoResp.setStatus(res);
    }
    if (pathInfoResp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return pathInfoResp.getStatus();
    } else if (pathInfoResp.getPathList() != null && !pathInfoResp.getPathList().isEmpty()) {
      return RpcUtils.getStatus(
          TSStatusCode.METADATA_ERROR.getStatusCode(),
          String.format(
              ManagerMessages
                  .MESSAGE_TEMPLATE_ARG_HAS_BEEN_SET_ON_MTREE_CANNOT_BE_DROPPED_NOW_B8AC5437,
              templateName));
    }

    // execute drop template
    try {
      return getConsensusManager().write(new DropSchemaTemplatePlan(templateName));
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      TSStatus result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
      return result;
    }
  }

  public synchronized TSStatus extendSchemaTemplate(
      final TemplateExtendInfo templateExtendInfo, final boolean isGeneratedByPipe) {
    if (templateExtendInfo.getEncodings() != null) {
      for (int i = 0; i < templateExtendInfo.getDataTypes().size(); i++) {
        try {
          SchemaUtils.checkDataTypeWithEncoding(
              templateExtendInfo.getDataTypes().get(i), templateExtendInfo.getEncodings().get(i));
        } catch (final MetadataException e) {
          return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
        }
      }
    }

    final TemplateInfoResp resp =
        clusterSchemaInfo.getTemplate(
            new GetSchemaTemplatePlan(templateExtendInfo.getTemplateName()));
    if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return resp.getStatus();
    }

    Template template = resp.getTemplateList().get(0);
    List<String> intersectionMeasurements =
        templateExtendInfo.updateAsDifferenceAndGetIntersection(template.getSchemaMap().keySet());

    if (templateExtendInfo.isEmpty()) {
      if (intersectionMeasurements.isEmpty()) {
        return RpcUtils.SUCCESS_STATUS;
      } else {
        return RpcUtils.getStatus(
            TSStatusCode.MEASUREMENT_ALREADY_EXISTS_IN_TEMPLATE,
            String.format(
                ManagerMessages
                    .MESSAGE_MEASUREMENT_ARG_ALREADY_EXIST_IN_SCHEMAENGINE_TEMPLATE_ARG_26339B5F,
                intersectionMeasurements,
                template.getName()));
      }
    }

    ExtendSchemaTemplatePlan extendSchemaTemplatePlan =
        new ExtendSchemaTemplatePlan(templateExtendInfo);
    TSStatus status;
    try {
      status =
          getConsensusManager()
              .write(
                  isGeneratedByPipe
                      ? new PipeEnrichedPlan(extendSchemaTemplatePlan)
                      : extendSchemaTemplatePlan);
    } catch (ConsensusException e) {
      LOGGER.warn(CONSENSUS_WRITE_ERROR, e);
      status = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      status.setMessage(e.getMessage());
    }
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }

    template =
        clusterSchemaInfo
            .getTemplate(new GetSchemaTemplatePlan(templateExtendInfo.getTemplateName()))
            .getTemplateList()
            .get(0);

    TUpdateTemplateReq updateTemplateReq = new TUpdateTemplateReq();
    updateTemplateReq.setType(TemplateInternalRPCUpdateType.UPDATE_TEMPLATE_INFO.toByte());
    updateTemplateReq.setTemplateInfo(
        TemplateInternalRPCUtil.generateUpdateTemplateInfoBytes(template));

    Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        configManager.getNodeManager().getRegisteredDataNodeLocations();

    DataNodeAsyncRequestContext<TUpdateTemplateReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.UPDATE_TEMPLATE, updateTemplateReq, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    Map<Integer, TSStatus> statusMap = clientHandler.getResponseMap();
    for (Map.Entry<Integer, TSStatus> entry : statusMap.entrySet()) {
      if (entry.getValue().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.warn(
            ManagerMessages.FAILED_TO_SYNC_TEMPLATE_EXTENSION_INFO_TO_DATANODE,
            template.getName(),
            dataNodeLocationMap.get(entry.getKey()));
        return RpcUtils.getStatus(
            TSStatusCode.EXECUTE_STATEMENT_ERROR,
            String.format(
                ManagerMessages
                    .MESSAGE_FAILED_TO_SYNC_TEMPLATE_ARG_EXTENSION_INFO_TO_DATANODE_ARG_66326847,
                template.getName(),
                dataNodeLocationMap.get(entry.getKey())));
      }
    }

    if (intersectionMeasurements.isEmpty()) {
      return RpcUtils.SUCCESS_STATUS;
    } else {
      return RpcUtils.getStatus(
          TSStatusCode.MEASUREMENT_ALREADY_EXISTS_IN_TEMPLATE,
          String.format(
              ManagerMessages
                  .MESSAGE_MEASUREMENT_ARG_ALREADY_EXIST_IN_SCHEMAENGINE_TEMPLATE_ARG_26339B5F,
              intersectionMeasurements,
              template.getName()));
    }
  }

  // region table management

  public TShowTableResp showTables(final String database, final boolean isDetails) {
    try {
      return ((ShowTableResp)
              configManager.getConsensusManager().read(new ShowTablePlan(database, isDetails)))
          .convertToTShowTableResp();
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TShowTableResp(res);
    }
  }

  public TShowTable4InformationSchemaResp showTables4InformationSchema() {
    try {
      return ((ShowTable4InformationSchemaResp)
              configManager.getConsensusManager().read(new ShowTable4InformationSchemaPlan()))
          .convertToTShowTable4InformationSchemaResp();
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TShowTable4InformationSchemaResp(res);
    }
  }

  public TDescTableResp describeTable(
      final String database, final String tableName, final boolean isDetails) {
    try {
      return ((DescTableResp)
              configManager
                  .getConsensusManager()
                  .read(new DescTablePlan(database, tableName, isDetails)))
          .convertToTDescTableResp();
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TDescTableResp(res);
    }
  }

  public TDescTable4InformationSchemaResp describeTables4InformationSchema() {
    try {
      return ((DescTable4InformationSchemaResp)
              configManager.getConsensusManager().read(new DescTable4InformationSchemaPlan()))
          .convertToTDescTable4InformationSchemaResp();
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TDescTable4InformationSchemaResp(res);
    }
  }

  public TFetchTableResp fetchTables(
      final Map<String, Set<String>> fetchTableMap, Set<TableNodeStatus> tableNodeStatus) {
    try {
      return ((FetchTableResp)
              configManager
                  .getConsensusManager()
                  .read(new FetchTablePlan(fetchTableMap, tableNodeStatus)))
          .convertToTFetchTableResp();
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new TFetchTableResp(res);
    }
  }

  public byte[] getAllTableInfoForDataNodeActivation() {
    // To guarantee the safety of fetched tables
    // If DataNode discovered that the table is being altered, it will fetch it from configNode, and
    // if it's still in execution, it can use the table temporarily
    // However, if the database is deleting then it must fetch it from configNode, or else the table
    // is considered to be non exist
    final Map<String, List<String>> alteringTables =
        configManager.getProcedureManager().getAllExecutingTables();
    final Map<String, List<TsTable>> usingTableMap = clusterSchemaInfo.getAllUsingTables();
    final Map<String, List<TsTable>> allPreDeleteTables = clusterSchemaInfo.getAllPreDeleteTables();
    // the specialStatusMap will hold the PreCreate/PreDelete/altering table(NonCommittableTsTable)
    final Map<String, List<TsTable>> specialStatusMap = clusterSchemaInfo.getAllPreCreateTables();

    for (Map.Entry<String, List<String>> databaseEntry : alteringTables.entrySet()) {
      String databaseName = databaseEntry.getKey();
      List<String> alteringTableList = databaseEntry.getValue();
      List<TsTable> speicalMapList =
          specialStatusMap.computeIfAbsent(databaseName, name -> new ArrayList<>());

      // 1. if the alteringTableList is null, means that executing the drop database is going on
      if (Objects.isNull(alteringTableList)) {
        List<TsTable> relatedTables = usingTableMap.remove(databaseName);
        // The database schema may already be removed while its deletion procedure is still running.
        if (Objects.nonNull(relatedTables)) {
          relatedTables.forEach(
              table -> speicalMapList.add(new NonCommittableTsTable(table.getTableName())));
        }
      } else {
        // 2. if the table has existed, the procedure is modifying it.
        // so the usingTableMap and specialStatusMap both hold it
        speicalMapList.addAll(
            alteringTableList.stream()
                .map(NonCommittableTsTable::new)
                .collect(Collectors.toList()));
      }
    }
    // 3. deal with the pre_delete status table, add the PreDeleteTsTable table
    for (Map.Entry<String, List<TsTable>> entry : allPreDeleteTables.entrySet()) {
      String databaseName = entry.getKey();
      List<TsTable> preDeleteTables = entry.getValue();
      specialStatusMap
          .computeIfAbsent(databaseName, name -> new ArrayList<>())
          .addAll(
              preDeleteTables.stream()
                  .map(tsTable -> new PreDeleteTsTable(tsTable.getTableName()))
                  .collect(Collectors.toList()));
    }
    return TsTableInternalRPCUtil.serializeTableInitializationInfo(usingTableMap, specialStatusMap);
  }

  // endregion

  /**
   * Only leader use this interface. Get the remain schema quota of specified schema region.
   *
   * @return pair of <series quota, device quota>, -1 means no limit
   */
  public Pair<Long, Long> getSchemaQuotaRemain() {
    boolean isDeviceLimit = schemaQuotaStatistics.getDeviceThreshold() != -1;
    boolean isSeriesLimit = schemaQuotaStatistics.getSeriesThreshold() != -1;
    if (isSeriesLimit || isDeviceLimit) {
      Set<Integer> schemaPartitionSet = getPartitionManager().getAllSchemaPartition();
      return new Pair<>(
          isSeriesLimit ? schemaQuotaStatistics.getSeriesQuotaRemain(schemaPartitionSet) : -1L,
          isDeviceLimit ? schemaQuotaStatistics.getDeviceQuotaRemain(schemaPartitionSet) : -1L);
    } else {
      return new Pair<>(-1L, -1L);
    }
  }

  public void updateTimeSeriesUsage(final Map<Integer, Long> seriesUsage) {
    schemaQuotaStatistics.updateTimeSeriesUsage(seriesUsage);
  }

  public void updateDeviceUsage(final Map<Integer, Long> deviceUsage) {
    schemaQuotaStatistics.updateDeviceUsage(deviceUsage);
  }

  public void updateSchemaQuotaConfiguration(
      final long seriesThreshold, final long deviceThreshold) {
    schemaQuotaStatistics.setDeviceThreshold(deviceThreshold);
    schemaQuotaStatistics.setSeriesThreshold(seriesThreshold);
  }

  public Optional<TsTable> getTableIfExists(final String database, final String tableName)
      throws MetadataException {
    return clusterSchemaInfo.getTsTableIfExists(database, tableName).map(Pair::getLeft);
  }

  public Optional<Pair<TsTable, TableNodeStatus>> getTableAndStatusIfExists(
      final String database, final String tableName) throws MetadataException {
    return clusterSchemaInfo.getTsTableIfExists(database, tableName);
  }

  /**
   * The table must exist and must not be in the pre-delete status.
   *
   * @return the table node, or empty when the table does not exist
   */
  private Optional<ConfigTableNode> getTableNodeForModification(
      final String database, final String tableName) throws MetadataException {
    final Optional<ConfigTableNode> tableNodeOptional =
        clusterSchemaInfo.getTableNodeIfExists(database, tableName);
    if (tableNodeOptional.isPresent()
        && TableNodeStatus.PRE_DELETE == tableNodeOptional.get().getStatus()) {
      throw new TableInDeletionException(database, tableName);
    }
    return tableNodeOptional;
  }

  public Optional<TsTable> getTableWithUsingStatusIfExists(
      final String database, final String tableName) throws MetadataException {
    return getTableNodeForModification(database, tableName).map(ConfigTableNode::getTable);
  }

  /**
   * The new column names must not belong to a column whose deletion or data type change has not
   * finished, otherwise the column being added would collide with it.
   *
   * @return the table, or empty when the table does not exist
   */
  public Optional<TsTable> checkTableAndColumnsForAddition(
      final String database,
      final String tableName,
      final List<TsTableColumnSchema> columnSchemaList)
      throws MetadataException {
    final Optional<ConfigTableNode> tableNodeOptional =
        getTableNodeForModification(database, tableName);
    if (tableNodeOptional.isEmpty()) {
      return Optional.empty();
    }
    final ConfigTableNode tableNode = tableNodeOptional.get();
    for (final TsTableColumnSchema columnSchema : columnSchemaList) {
      final String columnName = columnSchema.getColumnName();
      checkColumnNotDeleting(tableNode, database, tableName, columnName);
      checkColumnNotAltering(tableNode, database, tableName, columnName);
    }
    return Optional.of(tableNode.getTable());
  }

  /**
   * The column must not be one whose deletion has not finished. A pending data type change is
   * allowed here: the new type replaces the pending one.
   *
   * @return the table, or empty when the table does not exist
   */
  public Optional<TsTable> checkTableAndColumnForAltering(
      final String database, final String tableName, final String columnName)
      throws MetadataException {
    final Optional<ConfigTableNode> tableNodeOptional =
        getTableNodeForModification(database, tableName);
    if (tableNodeOptional.isEmpty()) {
      return Optional.empty();
    }
    final ConfigTableNode tableNode = tableNodeOptional.get();
    checkColumnNotDeleting(tableNode, database, tableName, columnName);
    return Optional.of(tableNode.getTable());
  }

  /**
   * Neither the old nor the new column name may belong to a column whose deletion or data type
   * change has not finished.
   *
   * @return the table, or empty when the table does not exist
   */
  public Optional<TsTable> checkTableAndColumnsForRenaming(
      final String database, final String tableName, final String oldName, final String newName)
      throws MetadataException {
    final Optional<ConfigTableNode> tableNodeOptional =
        getTableNodeForModification(database, tableName);
    if (tableNodeOptional.isEmpty()) {
      return Optional.empty();
    }
    final ConfigTableNode tableNode = tableNodeOptional.get();
    checkColumnNotDeleting(tableNode, database, tableName, oldName);
    checkColumnNotAltering(tableNode, database, tableName, oldName);
    checkColumnNotDeleting(tableNode, database, tableName, newName);
    checkColumnNotAltering(tableNode, database, tableName, newName);
    return Optional.of(tableNode.getTable());
  }

  private void checkColumnNotDeleting(
      final ConfigTableNode tableNode,
      final String database,
      final String tableName,
      final String columnName)
      throws ColumnInDeletionException {
    if (tableNode.getPreDeletedColumns().contains(columnName)) {
      throw new ColumnInDeletionException(database, tableName, columnName);
    }
  }

  private void checkColumnNotAltering(
      final ConfigTableNode tableNode,
      final String database,
      final String tableName,
      final String columnName)
      throws ColumnInAlterException {
    if (tableNode.getPreAlteredColumns().containsKey(columnName)) {
      throw new ColumnInAlterException(database, tableName, columnName);
    }
  }

  public Pair<TSStatus, TsTable> tableColumnCheckForColumnExtension(
      final String database,
      final String tableName,
      final List<TsTableColumnSchema> columnSchemaList,
      final boolean isTableView)
      throws MetadataException {
    final TsTable originalTable =
        checkTableAndColumnsForAddition(database, tableName, columnSchemaList).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    final Optional<Pair<TSStatus, TsTable>> result =
        checkTable4View(database, originalTable, isTableView);
    if (result.isPresent()) {
      return result.get();
    }

    // the table read above is a copy, which this check expands and returns
    final String errorMsg =
        String.format(
            ManagerMessages
                .MESSAGE_COLUMN_ARG_ALREADY_EXISTS_OR_ITS_SOURCE_MEASUREMENT_IS_ALREADY_MAPPED_8421FEAD,
            columnSchemaList.stream()
                .map(TsTableColumnSchema::getColumnName)
                .collect(Collectors.joining(", ")));

    final AtomicBoolean hasObject = new AtomicBoolean(false);
    if (originalTable.getPropValue(TreeViewSchema.TREE_PATH_PATTERN).isEmpty()) {
      checkColumnSchema(originalTable, columnSchemaList, hasObject);
    } else {
      // only for tree_to_table view
      checkColumnSchemaForTree2TableView(originalTable, columnSchemaList, hasObject);
    }

    if (columnSchemaList.isEmpty()) {
      return new Pair<>(RpcUtils.getStatus(TSStatusCode.COLUMN_ALREADY_EXISTS, errorMsg), null);
    }

    if (hasObject.get()) {
      originalTable.checkTableNameAndObjectNames4Object();
    }
    return new Pair<>(StatusUtils.OK, originalTable);
  }

  private static void checkColumnSchema(
      TsTable table, List<TsTableColumnSchema> columnSchemaList, AtomicBoolean hasObject) {
    columnSchemaList.removeIf(
        columnSchema -> {
          if (Objects.isNull(table.getColumnSchema(columnSchema.getColumnName()))) {
            if (columnSchema.getDataType().equals(TSDataType.OBJECT)) {
              hasObject.set(true);
            }
            table.addColumnSchema(columnSchema);
            return false;
          }
          return true;
        });
  }

  private static void checkColumnSchemaForTree2TableView(
      final TsTable view,
      final List<TsTableColumnSchema> columnSchemaList,
      final AtomicBoolean hasObject) {
    Set<String> existingColumnNames =
        view.getColumnList().stream()
            .map(TsTableColumnSchema::getColumnName)
            .collect(Collectors.toSet());
    final Set<String> originalNames = TreeViewSchema.getSourceNames(view);

    columnSchemaList.removeIf(
        columnSchema -> {
          if (existingColumnNames.contains(columnSchema.getColumnName())) {
            return true;
          }

          // The original time series can only be referenced once.
          final String originalName = TreeViewSchema.getSourceName(columnSchema);
          if (originalNames.contains(originalName)) {
            return true;
          }

          if (columnSchema.getDataType().equals(TSDataType.OBJECT)) {
            hasObject.set(true);
          }

          existingColumnNames.add(columnSchema.getColumnName());
          originalNames.add(originalName);
          view.addColumnSchema(columnSchema);
          return false;
        });
  }

  public Pair<TSStatus, TsTable> tableColumnCheckForColumnAltering(
      final String database,
      final String tableName,
      final String columnName,
      final TSDataType dataType,
      final boolean isGeneratedByPipe)
      throws MetadataException {
    final TsTable originalTable =
        checkTableAndColumnForAltering(database, tableName, columnName).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    TSStatus tsStatus =
        executePlan(
            new PreAlterColumnDataTypePlan(database, tableName, columnName, dataType),
            isGeneratedByPipe);
    if (tsStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return new Pair<>(tsStatus, null);
    }

    // the table read above is a copy, which this check alters and returns
    TsTableColumnSchema tsTableColumnSchema = originalTable.getColumnSchema(columnName);
    tsTableColumnSchema.setDataType(dataType);
    if (tsTableColumnSchema instanceof FieldColumnSchema) {
      FieldColumnSchema fieldColumnSchema = ((FieldColumnSchema) tsTableColumnSchema);
      fieldColumnSchema.setEncoding(
          SchemaUtils.getDataTypeCompatibleEncoding(dataType, fieldColumnSchema.getEncoding()));
    }

    return new Pair<>(RpcUtils.SUCCESS_STATUS, originalTable);
  }

  public Pair<TSStatus, TsTable> tableColumnCheckForColumnRenaming(
      final String database,
      final String tableName,
      final String oldName,
      final String newName,
      final boolean isTableView)
      throws MetadataException {
    final TsTable originalTable =
        checkTableAndColumnsForRenaming(database, tableName, oldName, newName).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    final Optional<Pair<TSStatus, TsTable>> result =
        checkTable4View(database, originalTable, isTableView);
    if (result.isPresent()) {
      return result.get();
    }

    final TsTableColumnSchema schema = originalTable.getColumnSchema(oldName);
    if (Objects.isNull(schema)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.COLUMN_NOT_EXISTS,
              String.format(ManagerMessages.MESSAGE_COLUMN_ARG_DOES_NOT_EXIST_FF67AE82, oldName)),
          null);
    }

    if (schema.getColumnCategory() == TsTableColumnCategory.TIME) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.COLUMN_CATEGORY_MISMATCH,
              ManagerMessages.MESSAGE_THE_RENAMING_FOR_TIME_COLUMN_IS_NOT_SUPPORTED_409B946E),
          null);
    }

    if (Objects.nonNull(originalTable.getColumnSchema(newName))) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.COLUMN_ALREADY_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_THE_NEW_COLUMN_NAME_ARG_ALREADY_EXISTS_726B75C0,
                  String.valueOf(newName))),
          null);
    }

    // the table read above is a copy, which this check renames and returns
    originalTable.renameColumnSchema(oldName, newName);

    return new Pair<>(RpcUtils.SUCCESS_STATUS, originalTable);
  }

  public Pair<TSStatus, TsTable> tableCheckForRenaming(
      final String database,
      final String tableName,
      final String newName,
      final boolean isTableView)
      throws MetadataException {
    final TsTable originalTable = getTableWithUsingStatusIfExists(database, tableName).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    final Optional<Pair<TSStatus, TsTable>> result =
        checkTable4View(database, originalTable, isTableView);
    if (result.isPresent()) {
      return result.get();
    }

    if (getTableIfExists(database, newName).isPresent()) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_ALREADY_EXISTS,
              String.format(ProcedureMessages.TABLE_ALREADY_EXISTS, database, newName)),
          null);
    }

    // the table read above is a copy, which this check renames and returns
    originalTable.renameTable(newName);
    return new Pair<>(RpcUtils.SUCCESS_STATUS, originalTable);
  }

  public TSStatus executePlan(final ConfigPhysicalPlan plan, final boolean isGeneratedByPipe) {
    try {
      return getConsensusManager().write(isGeneratedByPipe ? new PipeEnrichedPlan(plan) : plan);
    } catch (final ConsensusException e) {
      LOGGER.warn(e.getMessage(), e);
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
    }
  }

  public TSStatus setTableComment(
      final String database,
      final String tableName,
      final String comment,
      final boolean isView,
      final boolean isGeneratedByPipe) {
    final SetTableCommentPlan setTableCommentPlan =
        isView
            ? new SetViewCommentPlan(database, tableName, comment)
            : new SetTableCommentPlan(database, tableName, comment);
    try {
      return getConsensusManager()
          .write(
              isGeneratedByPipe ? new PipeEnrichedPlan(setTableCommentPlan) : setTableCommentPlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(e.getMessage(), e);
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
    }
  }

  public TSStatus setTableColumnComment(
      final String database,
      final String tableName,
      final String columnName,
      final String comment,
      final boolean isGeneratedByPipe) {
    final SetTableColumnCommentPlan setTableColumnCommentPlan =
        new SetTableColumnCommentPlan(database, tableName, columnName, comment);
    try {
      return getConsensusManager()
          .write(
              isGeneratedByPipe
                  ? new PipeEnrichedPlan(setTableColumnCommentPlan)
                  : setTableColumnCommentPlan);
    } catch (final ConsensusException e) {
      LOGGER.warn(e.getMessage(), e);
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
    }
  }

  public Pair<TSStatus, TsTable> updateTableProperties(
      final String database,
      final String tableName,
      final Map<String, String> originalProperties,
      final Map<String, String> updatedProperties,
      final boolean isTableView)
      throws MetadataException {
    final TsTable originalTable =
        getTableWithUsingStatusIfExists(database, tableName).map(TsTable::new).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    final Optional<Pair<TSStatus, TsTable>> result =
        checkTable4View(database, originalTable, isTableView);
    if (result.isPresent()) {
      return result.get();
    }

    if (isTableView && updatedProperties.containsKey(TsTable.NEED_LAST_CACHE_PROPERTY)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.SEMANTIC_ERROR, TreeViewSchema.UNSUPPORTED_NEED_LAST_CACHE_PROPERTY),
          null);
    }

    // Resolve DEFAULT before comparing properties and preparing the table sent to DataNodes.
    if (updatedProperties.containsKey(TsTable.TTL_PROPERTY)
        && Objects.isNull(updatedProperties.get(TsTable.TTL_PROPERTY))) {
      try {
        final TDatabaseSchema schema = getDatabaseSchemaByName(database);
        updatedProperties.put(
            TsTable.TTL_PROPERTY,
            schema.isSetTTL() && schema.getTTL() != Long.MAX_VALUE
                ? String.valueOf(schema.getTTL())
                : IoTDBConstant.TTL_INFINITE);
      } catch (final DatabaseNotExistsException e) {
        throw new MetadataException(e);
      }
    }

    updatedProperties
        .keySet()
        .removeIf(
            key -> {
              if (TsTable.TTL_PROPERTY.equals(key)
                  && IoTDBConstant.TTL_INFINITE.equalsIgnoreCase(updatedProperties.get(key))) {
                return IoTDBConstant.TTL_INFINITE.equalsIgnoreCase(
                    originalTable.getPropValue(key).orElse(IoTDBConstant.TTL_INFINITE));
              }
              return Objects.equals(
                  updatedProperties.get(key), originalTable.getPropValue(key).orElse(null));
            });
    if (updatedProperties.isEmpty()) {
      return new Pair<>(RpcUtils.SUCCESS_STATUS, null);
    }

    final TDatabaseSchema databaseSchema;
    try {
      databaseSchema =
          updatedProperties.containsKey(TsTable.NEED_LAST_CACHE_PROPERTY)
                  && Objects.isNull(updatedProperties.get(TsTable.NEED_LAST_CACHE_PROPERTY))
              ? getDatabaseSchemaByName(database)
              : null;
    } catch (final DatabaseNotExistsException e) {
      throw new MetadataException(e);
    }

    // the table read above is a copy, which this check updates and returns
    updatedProperties.forEach(
        (k, v) -> {
          originalProperties.put(k, originalTable.getPropValue(k).orElse(null));
          if (Objects.nonNull(v)) {
            originalTable.addProp(k, v);
          } else if (TsTable.NEED_LAST_CACHE_PROPERTY.equals(k)
              && Objects.nonNull(databaseSchema)
              && databaseSchema.isSetNeedLastCache()) {
            originalTable.addProp(k, String.valueOf(databaseSchema.isNeedLastCache()));
          } else {
            originalTable.removeProp(k);
          }
        });
    return new Pair<>(RpcUtils.SUCCESS_STATUS, originalTable);
  }

  public Pair<TSStatus, TsTable> updateTableColumnProperties(
      final String database,
      final String tableName,
      final String columnName,
      final Map<String, String> originalProperties,
      final Map<String, String> updatedProperties)
      throws MetadataException {
    final TsTable originalTable = getTableIfExists(database, tableName).orElse(null);

    if (Objects.isNull(originalTable)) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.TABLE_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_TABLE_ARG_ARG_DOES_NOT_EXIST_8D6D421C,
                  database,
                  tableName)),
          null);
    }

    final Optional<Pair<TSStatus, TsTable>> result =
        checkTable4View(database, originalTable, false);
    if (result.isPresent()) {
      return result.get();
    }

    if (Objects.isNull(originalTable.getColumnSchema(columnName))) {
      return new Pair<>(
          RpcUtils.getStatus(
              TSStatusCode.COLUMN_NOT_EXISTS,
              String.format(
                  ManagerMessages.MESSAGE_COLUMN_ARG_DOES_NOT_EXIST_FF67AE82, columnName)),
          null);
    }

    // the table read above is a copy, which this check updates and returns
    final TsTableColumnSchema updatedColumn = originalTable.getColumnSchema(columnName);
    updatedProperties
        .keySet()
        .removeIf(
            key -> Objects.equals(updatedProperties.get(key), updatedColumn.getProps().get(key)));
    if (updatedProperties.isEmpty()) {
      return new Pair<>(RpcUtils.SUCCESS_STATUS, null);
    }

    for (final Map.Entry<String, String> entry : updatedProperties.entrySet()) {
      final String key = entry.getKey();
      final String value = entry.getValue();
      originalProperties.put(key, updatedColumn.getProps().get(key));
      if (Objects.nonNull(value)) {
        updatedColumn.getProps().put(key, value);
      } else {
        updatedColumn.getProps().remove(key);
      }
    }

    return new Pair<>(RpcUtils.SUCCESS_STATUS, originalTable);
  }

  private void invalidateLastCache(final String database) {
    final Map<Integer, TDataNodeLocation> dataNodeLocationMap =
        getNodeManager().getRegisteredDataNodeLocations();
    final DataNodeAsyncRequestContext<String, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.INVALIDATE_LAST_CACHE, database, dataNodeLocationMap);
    CnToDnInternalServiceAsyncRequestManager.getInstance().sendAsyncRequestWithRetry(clientHandler);
    clientHandler
        .getResponseMap()
        .forEach(
            (dataNodeId, status) -> {
              if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                LOGGER.warn(
                    ManagerMessages
                        .LOG_FAILED_TO_INVALIDATE_LAST_CACHE_OF_DATABASE_ARG_ON_DATANODE_ARG_STATUS_ARG_E0B53CBD,
                    database,
                    dataNodeId,
                    status);
              }
            });
  }

  public static Optional<Pair<TSStatus, TsTable>> checkTable4View(
      final String database, final TsTable table, final boolean isView) {
    if (!isView && TreeViewSchema.isTreeViewTable(table)) {
      return Optional.of(
          new Pair<>(
              RpcUtils.getStatus(
                  TSStatusCode.SEMANTIC_ERROR,
                  String.format(
                      ManagerMessages
                          .MESSAGE_TABLE_ARG_ARG_IS_A_TREE_VIEW_TABLE_DOES_NOT_SUPPORT_ALTER_TABLE_931AAA09,
                      database,
                      table.getTableName())),
              null));
    }

    if (isView && !TreeViewSchema.isTreeViewTable(table)) {
      return Optional.of(
          new Pair<>(
              RpcUtils.getStatus(
                  TSStatusCode.SEMANTIC_ERROR,
                  String.format(
                      ManagerMessages
                          .MESSAGE_TABLE_ARG_ARG_IS_A_BASE_TABLE_DOES_NOT_SUPPORT_ALTER_VIEW_75E0E7D2,
                      database,
                      table.getTableName())),
              null));
    }

    return Optional.empty();
  }

  @TableModel
  public long getDatabaseMaxTTL(final String database) {
    return clusterSchemaInfo.getDatabaseMaxTTL(database);
  }

  public void clearSchemaQuotaCache() {
    schemaQuotaStatistics.clear();
  }

  private NodeManager getNodeManager() {
    return configManager.getNodeManager();
  }

  private PartitionManager getPartitionManager() {
    return configManager.getPartitionManager();
  }

  private ConsensusManager getConsensusManager() {
    return configManager.getConsensusManager();
  }
}
