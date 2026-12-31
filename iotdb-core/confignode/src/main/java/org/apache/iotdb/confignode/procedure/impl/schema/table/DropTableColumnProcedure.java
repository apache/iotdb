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

package org.apache.iotdb.confignode.procedure.impl.schema.table;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.confignode.client.async.CnToDnAsyncRequestType;
import org.apache.iotdb.confignode.client.async.CnToDnInternalServiceAsyncRequestManager;
import org.apache.iotdb.confignode.client.async.handlers.DataNodeAsyncRequestContext;
import org.apache.iotdb.confignode.consensus.request.write.table.CommitDeleteColumnPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.PreDeleteColumnPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.view.CommitDeleteViewColumnPlan;
import org.apache.iotdb.confignode.consensus.request.write.table.view.PreDeleteViewColumnPlan;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.lease.ClusterCachePropagator;
import org.apache.iotdb.confignode.procedure.ProcedureWithPendingCleanup;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.impl.schema.ModFileDeletionProgress;
import org.apache.iotdb.confignode.procedure.impl.schema.SchemaUtils;
import org.apache.iotdb.confignode.procedure.impl.schema.table.view.DropViewColumnProcedure;
import org.apache.iotdb.confignode.procedure.state.schema.DropTableColumnState;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.mpp.rpc.thrift.TDeleteColumnDataReq;
import org.apache.iotdb.mpp.rpc.thrift.TDropTableModProgress;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateColumnCacheReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

public class DropTableColumnProcedure
    extends AbstractAlterOrDropTableProcedure<DropTableColumnState>
    implements ProcedureWithPendingCleanup {

  private static final Logger LOGGER = LoggerFactory.getLogger(DropTableColumnProcedure.class);

  private String columnName;
  // Set by CHECK_AND_INVALIDATE_COLUMN; FIELD is only a placeholder for the initial state
  private TsTableColumnCategory columnCategory = TsTableColumnCategory.FIELD;
  private boolean isVariantColumn;
  private final ModFileDeletionProgress modProgress =
      new ModFileDeletionProgress(
          this::getProcId,
          () -> !isFinished() && getCurrentState() == DropTableColumnState.EXECUTE_ON_REGIONS);

  public DropTableColumnProcedure(final boolean isGeneratedByPipe) {
    super(isGeneratedByPipe);
  }

  public DropTableColumnProcedure(
      final String database,
      final String tableName,
      final String queryId,
      final String columnName,
      final boolean isGeneratedByPipe) {
    super(database, tableName, queryId, isGeneratedByPipe);
    this.columnName = columnName;
  }

  public String getColumnName() {
    return columnName;
  }

  public String getDropProgress() {
    if (isFinished()) {
      return getState().name();
    }
    final DropTableColumnState state = getCurrentState();
    return state == null ? getState().name() : state.name();
  }

  public TDropTableModProgress getModFileProgress() {
    return modProgress.snapshot();
  }

  public void updateModFileProgress() {
    modProgress.update();
  }

  @Override
  public boolean hasPendingCleanup() {
    return modProgress.hasPendingCleanup();
  }

  @Override
  public void retryPendingCleanup() {
    updateModFileProgress();
  }

  @Override
  protected String getActionMessage() {
    return ProcedureMessages.MESSAGE_DROP_TABLE_COLUMN_6FA1DB5F;
  }

  @Override
  protected Flow executeFromState(
      final ConfigNodeProcedureEnv env, final DropTableColumnState state)
      throws InterruptedException {
    final long startTime = System.currentTimeMillis();
    try {
      switch (state) {
        case CHECK_AND_INVALIDATE_COLUMN:
          LOGGER.info(
              ProcedureMessages.CHECK_AND_INVALIDATE_COLUMN_IN_WHEN_DROPPING_COLUMN,
              columnName,
              database,
              tableName);
          checkAndPreDeleteColumn(env);
          break;
        case INVALIDATE_CACHE:
          LOGGER.info(
              ProcedureMessages.INVALIDATING_CACHE_FOR_COLUMN_IN_WHEN_DROPPING_COLUMN,
              columnName,
              database,
              tableName);
          invalidateCache(env);
          break;
        case EXECUTE_ON_REGIONS:
          LOGGER.info(
              ProcedureMessages.EXECUTING_ON_REGION_FOR_COLUMN_IN_WHEN_DROPPING_COLUMN,
              columnName,
              database,
              tableName);
          executeOnRegions(env);
          break;
        case DROP_COLUMN:
          LOGGER.info(
              ProcedureMessages.DROPPING_COLUMN_IN_ON_CONFIGNODE, columnName, database, tableName);
          dropColumn(env);
          return Flow.NO_MORE_STATE;
        default:
          setFailure(
              new ProcedureException(ProcedureMessages.UNRECOGNIZED_DROPTABLECOLUMNSTATE + state));
          return Flow.NO_MORE_STATE;
      }
      return Flow.HAS_MORE_STATE;
    } finally {
      LOGGER.info(
          ProcedureMessages.DROPTABLECOLUMN_COSTS_MS,
          database,
          tableName,
          state,
          (System.currentTimeMillis() - startTime));
    }
  }

  private void checkAndPreDeleteColumn(final ConfigNodeProcedureEnv env) {
    final TSStatus status =
        SchemaUtils.executeInConsensusLayer(
            this instanceof DropViewColumnProcedure
                ? new PreDeleteViewColumnPlan(database, tableName, columnName)
                : new PreDeleteColumnPlan(database, tableName, columnName),
            env,
            LOGGER);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // ClusterSchemaInfo#preDeleteColumn encodes the drop kind of the column to be removed in the
      // message of the success status
      final byte dropKind = Byte.parseByte(status.getMessage());
      columnCategory = TsTableColumnCategory.decodeDropKindCategory(dropKind);
      isVariantColumn = TsTableColumnCategory.decodeDropKindIsVariant(dropKind);
      setNextState(DropTableColumnState.INVALIDATE_CACHE);
    } else {
      setFailure(new ProcedureException(new IoTDBException(status)));
    }
  }

  private void invalidateCache(final ConfigNodeProcedureEnv env) {
    TInvalidateColumnCacheReq req =
        new TInvalidateColumnCacheReq(
            database, tableName, columnName, columnCategory == TsTableColumnCategory.ATTRIBUTE);
    req.setColumnKind(TsTableColumnCategory.encodeDropKind(columnCategory, isVariantColumn));
    final boolean proceeded =
        new ClusterCachePropagator(SchemaUtils.filterFencedDataNode(env.getConfigManager()))
            .propagate(targets -> broadCastInvalidateCache(req, targets));

    if (!proceeded) {
      LOGGER.warn(
          ProcedureMessages.FAILED_TO_INVALIDATE_COLUMN_S_CACHE_OF_TABLE,
          isVariantColumn ? "VARIANT" : columnCategory.name(),
          columnName,
          database,
          tableName);
      setFailure(
          new ProcedureException(
              new MetadataException(
                  String.format(
                      ProcedureMessages.INVALIDATE_COLUMN_CACHE_FAILED_FOR_TABLE,
                      columnName,
                      database,
                      tableName))));
      return;
    }
    // View does not need to be executed on regions
    setNextState(
        this instanceof DropViewColumnProcedure
            ? DropTableColumnState.DROP_COLUMN
            : DropTableColumnState.EXECUTE_ON_REGIONS);
  }

  private Map<Integer, TSStatus> broadCastInvalidateCache(
      TInvalidateColumnCacheReq req, Map<Integer, TDataNodeLocation> targets) {

    final DataNodeAsyncRequestContext<TInvalidateColumnCacheReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.INVALIDATE_COLUMN_CACHE, req, targets);
    CnToDnInternalServiceAsyncRequestManager.getInstance()
        .sendAsyncRequest(
            clientHandler,
            ClusterCachePropagator.BROADCAST_RPC_RETRY,
            ClusterCachePropagator.BROADCAST_RPC_TIMEOUT_MS);
    return clientHandler.getResponseMap();
  }

  private void executeOnRegions(final ConfigNodeProcedureEnv env) {
    // Attribute columns live in schema regions only. Field columns live in data regions only, and
    // their data deletion writes mod files. Variant columns are field columns: the type bindings
    // live in schema regions while the column data lives in data regions, so both are cleaned.
    final boolean hasSchemaRegionPart =
        columnCategory == TsTableColumnCategory.ATTRIBUTE || isVariantColumn;
    final boolean hasDataRegionPart =
        columnCategory == TsTableColumnCategory.FIELD || isVariantColumn;
    final Map<TConsensusGroupId, TRegionReplicaSet> schemaRegionGroup =
        hasSchemaRegionPart
            ? env.getConfigManager().getRelatedSchemaRegionGroup4TableModel(database)
            : Collections.emptyMap();
    final Map<TConsensusGroupId, TRegionReplicaSet> dataRegionGroup =
        hasDataRegionPart
            ? env.getConfigManager().getRelatedDataRegionGroup4TableModel(database)
            : Collections.emptyMap();

    if (!schemaRegionGroup.isEmpty()) {
      // Schema-region column deletion does not write mod files.
      new TableRegionTaskExecutor<>(
              ProcedureMessages.MESSAGE_DELETE_DATA_FOR_DROP_TABLE_A678391E,
              env,
              schemaRegionGroup,
              CnToDnAsyncRequestType.DELETE_COLUMN_DATA,
              ((dataNodeLocation, consensusGroupIdList) ->
                  new TDeleteColumnDataReq(
                          new ArrayList<>(consensusGroupIdList),
                          tableName,
                          columnName,
                          columnCategory == TsTableColumnCategory.ATTRIBUTE)
                      .setProcedureId(getProcId())
                      .setColumnKind(
                          TsTableColumnCategory.encodeDropKind(columnCategory, isVariantColumn))
                      .setTrackModFileProgress(false)))
          .execute();
      // A failed schema-region task records the failure without throwing, so stop here instead of
      // dispatching the irreversible data-region deletion of an already failed procedure.
      if (isFailed()) {
        return;
      }
    }

    if (!dataRegionGroup.isEmpty()) {
      modProgress.setRegionCount(dataRegionGroup.size());
      modProgress.trackRegionReplicas(dataRegionGroup);
      new TableRegionTaskExecutor<>(
              ProcedureMessages.MESSAGE_DELETE_DATA_FOR_DROP_TABLE_A678391E,
              env,
              dataRegionGroup,
              CnToDnAsyncRequestType.DELETE_COLUMN_DATA,
              ((dataNodeLocation, consensusGroupIdList) -> {
                modProgress.trackRegions(dataNodeLocation, consensusGroupIdList);
                return new TDeleteColumnDataReq(
                        new ArrayList<>(consensusGroupIdList),
                        tableName,
                        columnName,
                        columnCategory == TsTableColumnCategory.ATTRIBUTE)
                    .setProcedureId(getProcId())
                    .setColumnKind(
                        TsTableColumnCategory.encodeDropKind(columnCategory, isVariantColumn))
                    .setTrackModFileProgress(true);
              }))
          .execute();
    }

    if (dataRegionGroup.isEmpty()) {
      // The deletion did not touch data regions, so no mod files were written.
      modProgress.finishWithoutModFiles();
      setNextState(DropTableColumnState.DROP_COLUMN);
    } else {
      modProgress.finish(() -> setNextState(DropTableColumnState.DROP_COLUMN));
    }
  }

  private void dropColumn(final ConfigNodeProcedureEnv env) {
    final TSStatus status =
        env.getConfigManager()
            .getClusterSchemaManager()
            .executePlan(
                this instanceof DropViewColumnProcedure
                    ? new CommitDeleteViewColumnPlan(database, tableName, columnName)
                    : new CommitDeleteColumnPlan(database, tableName, columnName),
                isGeneratedByPipe);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      setFailure(new ProcedureException(new IoTDBException(status)));
    }
  }

  /** The rollback of this procedure is a no-op, so it is never rolled back. */
  @Override
  protected boolean isRollbackSupported(final DropTableColumnState state) {
    return false;
  }

  @Override
  protected void rollbackState(
      final ConfigNodeProcedureEnv configNodeProcedureEnv,
      final DropTableColumnState dropTableState)
      throws IOException, InterruptedException, ProcedureException {
    // Do nothing
  }

  @Override
  protected DropTableColumnState getState(final int stateId) {
    return DropTableColumnState.values()[stateId];
  }

  @Override
  protected int getStateId(final DropTableColumnState dropTableColumnState) {
    return dropTableColumnState.ordinal();
  }

  @Override
  protected DropTableColumnState getInitialState() {
    return DropTableColumnState.CHECK_AND_INVALIDATE_COLUMN;
  }

  @Override
  public void serialize(final DataOutputStream stream) throws IOException {
    stream.writeShort(
        isGeneratedByPipe
            ? ProcedureType.PIPE_ENRICHED_DROP_TABLE_COLUMN_PROCEDURE.getTypeCode()
            : ProcedureType.DROP_TABLE_COLUMN_PROCEDURE.getTypeCode());
    innerSerialize(stream);
    modProgress.serialize(stream);
  }

  protected void innerSerialize(final DataOutputStream stream) throws IOException {
    super.serialize(stream);

    ReadWriteIOUtils.write(columnName, stream);
    stream.writeByte(TsTableColumnCategory.encodeDropKind(columnCategory, isVariantColumn));
  }

  @Override
  public void deserialize(final ByteBuffer byteBuffer) {
    super.deserialize(byteBuffer);

    this.columnName = ReadWriteIOUtils.readString(byteBuffer);
    // The old format stores the attribute flag as a boolean byte (0/1), which decodes as
    // FIELD/ATTRIBUTE
    final byte dropKind = ReadWriteIOUtils.readByte(byteBuffer);
    this.columnCategory = TsTableColumnCategory.decodeDropKindCategory(dropKind);
    this.isVariantColumn = TsTableColumnCategory.decodeDropKindIsVariant(dropKind);
    if (!(this instanceof DropViewColumnProcedure)) {
      modProgress.deserialize(byteBuffer);
    }
  }

  @Override
  public boolean equals(final Object o) {
    return super.equals(o)
        && Objects.equals(columnName, ((DropTableColumnProcedure) o).columnName)
        && columnCategory == ((DropTableColumnProcedure) o).columnCategory
        && isVariantColumn == ((DropTableColumnProcedure) o).isVariantColumn;
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), columnName, columnCategory, isVariantColumn);
  }
}
