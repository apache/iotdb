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
import org.apache.iotdb.confignode.client.async.CnToDnAsyncRequestType;
import org.apache.iotdb.confignode.client.async.CnToDnInternalServiceAsyncRequestManager;
import org.apache.iotdb.confignode.client.async.handlers.DataNodeAsyncRequestContext;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeDeleteDevicesPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeEnrichedPlan;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.ClusterManager;
import org.apache.iotdb.confignode.manager.lease.ClusterCachePropagator;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.impl.schema.DataNodeTSStatusTaskExecutor;
import org.apache.iotdb.confignode.procedure.impl.schema.SchemaUtils;
import org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceDeletionWithPatternAndFilterReq;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceDeletionWithPatternOrModReq;
import org.apache.iotdb.mpp.rpc.thrift.TTableDeviceInvalidateCacheReq;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.CHECK_TABLE_EXISTENCE;
import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.CLEAN_DATANODE_SCHEMA_CACHE;
import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.CONSTRUCT_BLACK_LIST;
import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.DELETE_DATA;
import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.DELETE_DEVICE_SCHEMA;
import static org.apache.iotdb.confignode.procedure.state.schema.DeleteDevicesState.DOUBLE_CLEAN_DATANODE_SCHEMA_CACHE;
import static org.apache.iotdb.rpc.TSStatusCode.TABLE_NOT_EXISTS;

public class DeleteDevicesProcedure extends AbstractAlterOrDropTableProcedure<DeleteDevicesState> {
  private static final Logger LOGGER = LoggerFactory.getLogger(DeleteDevicesProcedure.class);
  private byte[] patternBytes;
  private byte[] filterBytes;
  private byte[] modBytes;

  // Transient, will not be returned if once recovers
  private long deletedDevicesNum;

  public DeleteDevicesProcedure(final boolean isGeneratedByPipe) {
    super(isGeneratedByPipe);
  }

  public DeleteDevicesProcedure(
      final String database,
      final String tableName,
      final String queryId,
      final @Nonnull byte[] patternBytes,
      final @Nonnull byte[] filterBytes,
      final @Nonnull byte[] modBytes,
      final boolean isGeneratedByPipe) {
    super(database, tableName, queryId, isGeneratedByPipe);
    this.patternBytes = patternBytes;
    this.filterBytes = filterBytes;
    this.modBytes = modBytes;
  }

  @Override
  protected Flow executeFromState(final ConfigNodeProcedureEnv env, final DeleteDevicesState state)
      throws InterruptedException {
    final long startTime = System.currentTimeMillis();
    try {
      switch (state) {
        case CHECK_TABLE_EXISTENCE:
          LOGGER.info(ProcedureMessages.CHECK_THE_EXISTENCE_OF_TABLE, database, tableName);
          checkTableExistence(env);
          break;
        case CONSTRUCT_BLACK_LIST:
          LOGGER.info(
              ProcedureMessages.CONSTRUCT_SCHEMAENGINE_BLACK_LIST_OF_DEVICES_IN,
              database,
              tableName);
          constructBlackList(env);
          if (deletedDevicesNum > 0) {
            setNextState(CLEAN_DATANODE_SCHEMA_CACHE);
            break;
          } else {
            return Flow.NO_MORE_STATE;
          }
        case CLEAN_DATANODE_SCHEMA_CACHE:
          LOGGER.info(
              ProcedureMessages.INVALIDATE_CACHE_OF_DEVICES_IN_FIRST_TIME, database, tableName);
          if (invalidateCache(
              env,
              ProcedureMessages
                  .FAILED_TO_INVALIDATE_SCHEMAENGINE_CACHE_OF_DEVICES_IN_TABLE_FIRST_TIME)) {
            setNextState(DELETE_DATA);
          }
          break;
        case DELETE_DATA:
          LOGGER.info(ProcedureMessages.DELETE_DATA_OF_DEVICES_IN, database, tableName);
          deleteData(env);
          break;
        case DOUBLE_CLEAN_DATANODE_SCHEMA_CACHE:
          // TODO: A backfill of an attribute or variant snapshot fetched before
          //  DELETE_DEVICE_SCHEMA can land after this last invalidation and resurrect the deleted
          //  device in TableDeviceSchemaCache; the TsTable version check cannot catch it because
          //  DELETE DEVICES leaves the table unchanged. This state must not simply move after
          //  DELETE_DEVICE_SCHEMA: after the schema deletion there is no fence, a device with the
          //  same name may be created, and this patterned invalidation would wipe the new device's
          //  cache. Closing the gap needs a guard tied to the device deletion itself.
          LOGGER.info(
              ProcedureMessages.INVALIDATE_CACHE_OF_DEVICES_IN_SECOND_TIME, database, tableName);
          if (invalidateCache(
              env,
              ProcedureMessages
                  .FAILED_TO_INVALIDATE_SCHEMAENGINE_CACHE_OF_DEVICES_IN_TABLE_SECOND_TIME)) {
            setNextState(DELETE_DEVICE_SCHEMA);
          }
          break;
        case DELETE_DEVICE_SCHEMA:
          LOGGER.info(ProcedureMessages.DELETE_DEVICES_IN_IN_SCHEMAENGINE, database, tableName);
          deleteDeviceSchema(env);
          collectPayload4Pipe(env);
          return Flow.NO_MORE_STATE;
        default:
          setFailure(new ProcedureException(ProcedureMessages.UNRECOGNIZED_STATE + state));
          return Flow.NO_MORE_STATE;
      }
      return Flow.HAS_MORE_STATE;
    } finally {
      LOGGER.info(
          ProcedureMessages.DELETEDEVICES_COSTS_MS,
          state,
          (System.currentTimeMillis() - startTime));
    }
  }

  private void checkTableExistence(final ConfigNodeProcedureEnv env) {
    try {
      if (!env.getConfigManager()
          .getClusterSchemaManager()
          .getTableWithUsingStatusIfExists(database, tableName)
          .isPresent()) {
        setFailure(
            new ProcedureException(
                new IoTDBException(
                    String.format(ProcedureMessages.TABLE_NOT_EXISTS, database, tableName),
                    TABLE_NOT_EXISTS.getStatusCode())));
      } else {
        setNextState(CONSTRUCT_BLACK_LIST);
      }
    } catch (final MetadataException e) {
      setFailure(new ProcedureException(e));
    }
  }

  private void constructBlackList(final ConfigNodeProcedureEnv env) {
    final Map<TConsensusGroupId, TRegionReplicaSet> relatedSchemaRegionGroup =
        env.getConfigManager().getRelatedSchemaRegionGroup4TableModel(database);

    if (relatedSchemaRegionGroup.isEmpty()) {
      deletedDevicesNum = 0;
      return;
    }
    final DataNodeTSStatusTaskExecutor<TTableDeviceDeletionWithPatternAndFilterReq>
        deleteDevicesExecutor =
            new DataNodeTSStatusTaskExecutor<TTableDeviceDeletionWithPatternAndFilterReq>(
                env,
                relatedSchemaRegionGroup,
                false,
                CnToDnAsyncRequestType.CONSTRUCT_TABLE_DEVICE_BLACK_LIST,
                ((dataNodeLocation, consensusGroupIdList) ->
                    new TTableDeviceDeletionWithPatternAndFilterReq(
                        new ArrayList<>(consensusGroupIdList),
                        tableName,
                        ByteBuffer.wrap(patternBytes),
                        ByteBuffer.wrap(filterBytes)))) {
              @Override
              protected List<TConsensusGroupId> processResponseOfOneDataNode(
                  final TDataNodeLocation dataNodeLocation,
                  final List<TConsensusGroupId> consensusGroupIdList,
                  final TSStatus response) {
                return processResponseOfOneDataNodeWithSuccessResult(
                    dataNodeLocation, consensusGroupIdList, response);
              }

              @Override
              protected void onAllReplicasetFailure(
                  final TConsensusGroupId consensusGroupId,
                  final Set<TDataNodeLocation> dataNodeLocationSet) {
                setFailure(
                    new ProcedureException(
                        new MetadataException(
                            String.format(
                                ProcedureMessages
                                    .FOR_FAILED_WHEN_CONSTRUCT_BLACK_LIST_FOR_TABLE_BECAUSE_FAILED,
                                this.getClass().getSimpleName(),
                                database,
                                tableName,
                                consensusGroupId.type,
                                consensusGroupId.id,
                                printFailureMap()))));
                interruptTask();
              }
            };
    deleteDevicesExecutor.execute();

    deletedDevicesNum =
        !isFailed()
            ? deleteDevicesExecutor.getSuccessResult().stream()
                .mapToLong(resp -> Long.parseLong(resp.getMessage()))
                .reduce(Long::sum)
                .orElse(0L)
            : 0;
  }

  private boolean invalidateCache(final ConfigNodeProcedureEnv env, final String failureMessage) {
    TTableDeviceInvalidateCacheReq req =
        new TTableDeviceInvalidateCacheReq(database, tableName, ByteBuffer.wrap(patternBytes));
    boolean proceeded =
        new ClusterCachePropagator(SchemaUtils.filterFencedDataNode(env.getConfigManager()))
            .propagate(targets -> broadCastInvalidateCache(req, targets));

    if (!proceeded) {
      LOGGER.warn(failureMessage, database, tableName);
      setFailure(
          new ProcedureException(
              new MetadataException(ProcedureMessages.INVALIDATE_SCHEMAENGINE_CACHE_FAILED)));
      return false;
    }
    return true;
  }

  private Map<Integer, TSStatus> broadCastInvalidateCache(
      final TTableDeviceInvalidateCacheReq req, final Map<Integer, TDataNodeLocation> targets) {
    final DataNodeAsyncRequestContext<TTableDeviceInvalidateCacheReq, TSStatus> clientHandler =
        new DataNodeAsyncRequestContext<>(
            CnToDnAsyncRequestType.INVALIDATE_MATCHED_TABLE_DEVICE_CACHE, req, targets);
    CnToDnInternalServiceAsyncRequestManager.getInstance()
        .sendAsyncRequest(
            clientHandler,
            ClusterCachePropagator.BROADCAST_RPC_RETRY,
            ClusterCachePropagator.BROADCAST_RPC_TIMEOUT_MS);
    return clientHandler.getResponseMap();
  }

  private void deleteData(final ConfigNodeProcedureEnv env) {
    new TableRegionTaskExecutor<>(
            ProcedureMessages.MESSAGE_DELETE_DATA_FOR_TABLE_DEVICE_0FA6C84A,
            env,
            env.getConfigManager().getRelatedDataRegionGroup4TableModel(database),
            CnToDnAsyncRequestType.DELETE_DATA_FOR_TABLE_DEVICE,
            (dataNodeLocation, consensusGroupIdList) ->
                new TTableDeviceDeletionWithPatternOrModReq(
                    consensusGroupIdList, tableName, ByteBuffer.wrap(modBytes)))
        .execute();
    setNextState(DOUBLE_CLEAN_DATANODE_SCHEMA_CACHE);
  }

  private void deleteDeviceSchema(final ConfigNodeProcedureEnv env) {
    new TableRegionTaskExecutor<>(
            ProcedureMessages.MESSAGE_DELETE_TABLE_DEVICE_IN_BLACK_LIST_B93F1C9F,
            env,
            env.getConfigManager().getRelatedSchemaRegionGroup4TableModel(database),
            CnToDnAsyncRequestType.DELETE_TABLE_DEVICE_IN_BLACK_LIST,
            (dataNodeLocation, consensusGroupIdList) ->
                new TTableDeviceDeletionWithPatternOrModReq(
                    consensusGroupIdList, tableName, ByteBuffer.wrap(patternBytes)))
        .execute();
  }

  private void collectPayload4Pipe(final ConfigNodeProcedureEnv env) {
    TSStatus result;
    try {
      result =
          env.getConfigManager()
              .getConsensusManager()
              .write(
                  isGeneratedByPipe
                      ? new PipeEnrichedPlan(
                          new PipeDeleteDevicesPlan(
                              database, tableName, patternBytes, filterBytes, modBytes))
                      : new PipeDeleteDevicesPlan(
                          database, tableName, patternBytes, filterBytes, modBytes));
    } catch (final ConsensusException e) {
      LOGGER.warn(ClusterManager.CONSENSUS_WRITE_ERROR, e);
      result = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      result.setMessage(e.getMessage());
    }
    if (result.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(result.getMessage());
    }
  }

  @Override
  protected void rollbackState(
      final ConfigNodeProcedureEnv env, final DeleteDevicesState deleteDevicesState)
      throws IOException, InterruptedException, ProcedureException {
    if (deleteDevicesState == CONSTRUCT_BLACK_LIST) {
      new TableRegionTaskExecutor<>(
              ProcedureMessages.EXCEPTION_ROLL_BACK_TABLE_DEVICE_BLACK_LIST_DFE5A8CB,
              env,
              env.getConfigManager().getRelatedSchemaRegionGroup4TableModel(database),
              CnToDnAsyncRequestType.ROLLBACK_TABLE_DEVICE_BLACK_LIST,
              (dataNodeLocation, consensusGroupIdList) ->
                  new TTableDeviceDeletionWithPatternOrModReq(
                      consensusGroupIdList, tableName, ByteBuffer.wrap(patternBytes)))
          .execute();
    }
  }

  @Override
  protected boolean isRollbackSupported(final DeleteDevicesState deleteDevicesState) {
    switch (deleteDevicesState) {
      case CHECK_TABLE_EXISTENCE:
      case CONSTRUCT_BLACK_LIST:
      case CLEAN_DATANODE_SCHEMA_CACHE:
      case DELETE_DATA:
        return true;
      default:
        return false;
    }
  }

  public long getDeletedDevicesNum() {
    return deletedDevicesNum;
  }

  @Override
  protected DeleteDevicesState getState(final int stateId) {
    return DeleteDevicesState.values()[stateId];
  }

  @Override
  protected int getStateId(final DeleteDevicesState deleteDevicesState) {
    return deleteDevicesState.ordinal();
  }

  @Override
  protected DeleteDevicesState getInitialState() {
    return CHECK_TABLE_EXISTENCE;
  }

  @Override
  protected String getActionMessage() {
    // Not used
    return null;
  }

  @Override
  public void serialize(final DataOutputStream stream) throws IOException {
    stream.writeShort(
        isGeneratedByPipe
            ? ProcedureType.PIPE_ENRICHED_DELETE_DEVICES_PROCEDURE.getTypeCode()
            : ProcedureType.DELETE_DEVICES_PROCEDURE.getTypeCode());
    super.serialize(stream);

    ReadWriteIOUtils.write(patternBytes.length, stream);
    stream.write(patternBytes);
    ReadWriteIOUtils.write(filterBytes.length, stream);
    stream.write(filterBytes);
    ReadWriteIOUtils.write(modBytes.length, stream);
    stream.write(modBytes);
  }

  @Override
  public void deserialize(final ByteBuffer byteBuffer) {
    super.deserialize(byteBuffer);

    patternBytes = new byte[ReadWriteIOUtils.readInt(byteBuffer)];
    byteBuffer.get(patternBytes);
    filterBytes = new byte[ReadWriteIOUtils.readInt(byteBuffer)];
    byteBuffer.get(filterBytes);
    modBytes = new byte[ReadWriteIOUtils.readInt(byteBuffer)];
    byteBuffer.get(modBytes);
  }

  @Override
  public boolean equals(final Object o) {
    return super.equals(o)
        && Arrays.equals(this.patternBytes, ((DeleteDevicesProcedure) o).patternBytes)
        && Arrays.equals(this.filterBytes, ((DeleteDevicesProcedure) o).filterBytes)
        && Arrays.equals(this.modBytes, ((DeleteDevicesProcedure) o).modBytes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        super.hashCode(),
        Arrays.hashCode(patternBytes),
        Arrays.hashCode(filterBytes),
        Arrays.hashCode(modBytes));
  }
}
