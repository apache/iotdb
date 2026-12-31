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

package org.apache.iotdb.db.consensus.statemachine.schemaregion;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.consensus.ratis.utils.Utils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.statemachine.BaseStateMachine;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.source.schemaregion.SchemaRegionListeningQueue;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.GeneralRegionAttributeSecurityService;
import org.apache.iotdb.db.service.ExternalRPCService;
import org.apache.iotdb.db.tools.schema.SchemaRegionSnapshotParser;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

public class SchemaRegionStateMachine extends BaseStateMachine {

  private static final Logger logger = LoggerFactory.getLogger(SchemaRegionStateMachine.class);

  private final ISchemaRegion schemaRegion;
  private static final FragmentInstanceManager QUERY_INSTANCE_MANAGER =
      FragmentInstanceManager.getInstance();

  public SchemaRegionStateMachine(final ISchemaRegion schemaRegion) {
    this.schemaRegion = schemaRegion;
  }

  @Override
  public void start() {
    // Do nothing
  }

  @Override
  public void stop() {
    // Stop leader related service for schema pipe
    PipeDataNodeAgent.runtime().notifySchemaLeaderUnavailable(schemaRegion.getSchemaRegionId());
    GeneralRegionAttributeSecurityService.getInstance().stopBroadcast(schemaRegion);
  }

  @Override
  public void notifyLeaderChanged(final ConsensusGroupId groupId, final int newLeaderId) {
    if (newLeaderId != IoTDBDescriptor.getInstance().getConfig().getDataNodeId()) {
      logger.info(
          DataNodePipeMessages
              .PIPE_LOG_CURRENT_NODE_NODEID_IS_NO_LONGER_THE_SCHEMA_REGION_LEADER_FD783B3C,
          IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
          schemaRegion.getSchemaRegionId(),
          newLeaderId);
    }
  }

  @Override
  public void notifyNotLeader() {
    ExternalRPCService.getInstance().reclaimOneIdleServerConnection();

    final int dataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    logger.info(
        DataNodePipeMessages
            .PIPE_LOG_CURRENT_NODE_NODEID_IS_NO_LONGER_THE_SCHEMA_REGION_LEADER_12E06F99,
        dataNodeId,
        schemaRegion.getSchemaRegionId());

    // Shutdown leader related service for schema pipe
    PipeDataNodeAgent.runtime().notifySchemaLeaderUnavailable(schemaRegion.getSchemaRegionId());
    GeneralRegionAttributeSecurityService.getInstance().stopBroadcast(schemaRegion);

    logger.info(
        DataNodePipeMessages
            .PIPE_LOG_CURRENT_NODE_NODEID_IS_NO_LONGER_THE_SCHEMA_REGION_LEADER_3092822E,
        dataNodeId,
        schemaRegion.getSchemaRegionId());
  }

  @Override
  public void notifyLeaderReady() {
    logger.info(
        DataNodePipeMessages
            .PIPE_LOG_CURRENT_NODE_NODEID_BECOMES_SCHEMA_REGION_LEADER_REGIONID_46C70A32,
        IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
        schemaRegion.getSchemaRegionId());

    // Activate leader related service for schema pipe
    PipeDataNodeAgent.runtime().notifySchemaLeaderReady(schemaRegion.getSchemaRegionId());
    GeneralRegionAttributeSecurityService.getInstance().startBroadcast(schemaRegion);

    logger.info(
        DataNodePipeMessages
            .PIPE_LOG_CURRENT_NODE_NODEID_AS_SCHEMA_REGION_LEADER_REGIONID_IS_F00BFAC5,
        IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
        schemaRegion.getSchemaRegionId());
  }

  @Override
  public boolean isReadOnly() {
    return CommonDescriptor.getInstance().getConfig().isReadOnly();
  }

  @Override
  public boolean takeSnapshot(final File snapshotDir) {
    if (!schemaRegion.createSnapshot(snapshotDir)) {
      return false;
    }

    final SchemaRegionListeningQueue listener =
        PipeDataNodeAgent.runtime().schemaListenerIfPresent(schemaRegion.getSchemaRegionId());
    if (listener == null) {
      return true;
    }

    if (!listener.createSnapshot(snapshotDir)) {
      return false;
    }
    listen2Snapshot4PipeListener(true);
    return true;
  }

  @Override
  public boolean loadSnapshot(final File latestSnapshotRootDir) {
    try {
      // The boolean result must reflect whether the schema-region data was actually loaded, so
      // callers (e.g. the AddPeer flow and the Ratis snapshot-install path) can detect a real
      // failure instead of treating a fallback-to-empty load as success.
      final boolean loadSucceeded = schemaRegion.loadSnapshot(latestSnapshotRootDir);
      final SchemaRegionListeningQueue listener =
          PipeDataNodeAgent.runtime()
              .schemaListenerForSnapshotLoad(
                  schemaRegion.getSchemaRegionId(), latestSnapshotRootDir);
      if (listener != null) {
        listener.loadSnapshot(latestSnapshotRootDir);
        PipeDataNodeAgent.runtime().cleanupSchemaListenerIfUnused(schemaRegion.getSchemaRegionId());
        // We recompute the snapshot for pipe listener when loading snapshot
        // to recover the newest snapshot in cache
        listen2Snapshot4PipeListener(false);
      }
      return loadSucceeded;
    } catch (Exception e) {
      logger.error(
          DataNodePipeMessages.MESSAGE_FAILED_TO_LOAD_SNAPSHOT_FROM_ARG_9391AA27,
          latestSnapshotRootDir,
          e);
      return false;
    }
  }

  public void listen2Snapshot4PipeListener(final boolean isTmp) {
    final List<Path> snapshotPaths =
        SchemaRegionSnapshotParser.getSnapshotPaths(
            Utils.fromConsensusGroupIdToRaftGroupId(schemaRegion.getSchemaRegionId())
                .getUuid()
                .toString(),
            isTmp);
    final SchemaRegionListeningQueue listener =
        PipeDataNodeAgent.runtime().schemaListenerIfPresent(schemaRegion.getSchemaRegionId());
    if (listener == null) {
      return;
    }
    if (Objects.isNull(snapshotPaths) || Objects.isNull(snapshotPaths.get(0))) {
      if (listener.isOpened()) {
        logger.warn(
            DataNodePipeMessages
                .PIPE_LOG_SCHEMA_REGION_LISTENING_QUEUE_LISTEN_TO_SNAPSHOT_FAILED_64845A44,
            snapshotPaths);
      }
      return;
    }
    final Path tLogPath = snapshotPaths.get(1);
    final Path attributeSnapshotPath = snapshotPaths.get(2);
    // TODO: pass the variant column snapshot (snapshotPaths.get(3)) through the Pipe snapshot
    //  event, queue, sinks, seal request and receiver to translate2Statements
    listener.tryListenToSnapshot(
        snapshotPaths.get(0).toString(),
        // Transfer tLogSnapshot iff it exists and is non-empty
        Objects.nonNull(tLogPath) && tLogPath.toFile().length() > 0 ? tLogPath.toString() : null,
        Objects.nonNull(attributeSnapshotPath) && attributeSnapshotPath.toFile().length() > 0
            ? attributeSnapshotPath.toString()
            : null,
        schemaRegion.getDatabaseFullPath());
  }

  @Override
  public TSStatus write(final IConsensusRequest request) {
    try {
      final TSStatus result =
          ((PlanNode) request).accept(new SchemaExecutionVisitor(), schemaRegion);
      if (result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        final SchemaRegionListeningQueue listener =
            PipeDataNodeAgent.runtime().schemaListenerIfPresent(schemaRegion.getSchemaRegionId());
        if (listener != null) {
          listener.tryListenToNode((PlanNode) request);
        }
      }
      return result;
    } catch (final IllegalArgumentException e) {
      logger.error(e.getMessage(), e);
      return new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
  }

  @Override
  public DataSet read(final IConsensusRequest request) {
    final FragmentInstance fragmentInstance;
    try {
      fragmentInstance = getFragmentInstance(request);
    } catch (final IllegalArgumentException e) {
      logger.error(e.getMessage());
      return null;
    }
    logger.debug(
        DataNodePipeMessages
            .PIPE_LOG_SCHEMAREGIONSTATEMACHINE_EXECUTE_READ_PLAN_FRAGMENTINSTANCE_F85A001F,
        schemaRegion.getSchemaRegionId(),
        fragmentInstance.getId());
    try {
      return QUERY_INSTANCE_MANAGER.execSchemaQueryFragmentInstance(fragmentInstance, schemaRegion);
    } finally {
      fragmentInstance.closeUDFQueryScopeIfPresent();
    }
  }
}
