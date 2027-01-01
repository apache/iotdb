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

package org.apache.iotdb.consensus.ratis;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.consensus.IStateMachine;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.consensus.common.request.ByteBufferConsensusRequest;
import org.apache.iotdb.consensus.i18n.RatisMessages;
import org.apache.iotdb.consensus.ratis.metrics.RatisMetricsManager;
import org.apache.iotdb.consensus.ratis.utils.Retriable;
import org.apache.iotdb.consensus.ratis.utils.Utils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.FileUtils;
import org.apache.ratis.util.LifeCycle;
import org.apache.ratis.util.TimeDuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

public class ApplicationStateMachineProxy extends BaseStateMachine {

  private static final Logger logger = LoggerFactory.getLogger(ApplicationStateMachineProxy.class);
  private static final PerformanceOverviewMetrics PERFORMANCE_OVERVIEW_METRICS =
      PerformanceOverviewMetrics.getInstance();
  private final IStateMachine applicationStateMachine;
  private final SnapshotStorage snapshotStorage;
  private final RaftGroupId groupId;
  private final TConsensusGroupType consensusGroupType;
  private final BiConsumer<RaftGroupMemberId, RaftPeerId> leaderChangeListener;

  ApplicationStateMachineProxy(IStateMachine stateMachine, RaftGroupId id) {
    this(stateMachine, id, null);
  }

  ApplicationStateMachineProxy(
      IStateMachine stateMachine,
      RaftGroupId id,
      BiConsumer<RaftGroupMemberId, RaftPeerId> onLeaderChanged) {
    this.applicationStateMachine = stateMachine;
    this.leaderChangeListener = onLeaderChanged;
    this.groupId = id;
    snapshotStorage = new SnapshotStorage(applicationStateMachine, groupId);
    consensusGroupType = Utils.getConsensusGroupTypeFromPrefix(groupId.toString());
    applicationStateMachine.start();
  }

  @Override
  public void initialize(RaftServer raftServer, RaftGroupId raftGroupId, RaftStorage storage)
      throws IOException {
    getLifeCycle()
        .startAndTransition(
            () -> {
              snapshotStorage.init(storage);
              loadSnapshot(snapshotStorage.findLatestSnapshotDir());
            });
  }

  @Override
  public void reinitialize() throws IOException {
    setLastAppliedTermIndex(null);
    loadSnapshot(snapshotStorage.findLatestSnapshotDir());
    if (getLifeCycleState() == LifeCycle.State.PAUSED) {
      getLifeCycle().transition(LifeCycle.State.STARTING);
      getLifeCycle().transition(LifeCycle.State.RUNNING);
    }
  }

  @Override
  public void pause() {
    if (getLifeCycleState() == LifeCycle.State.RUNNING) {
      getLifeCycle().transition(LifeCycle.State.PAUSING);
      getLifeCycle().transition(LifeCycle.State.PAUSED);
    }
  }

  @Override
  public void close() throws IOException {
    getLifeCycle().checkStateAndClose(applicationStateMachine::stop);
  }

  @Override
  public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
    boolean isLeader = false;
    long writeToStateMachineStartTime = System.nanoTime();
    RaftProtos.LogEntryProto log = trx.getLogEntry();
    updateLastAppliedTermIndex(log.getTerm(), log.getIndex());

    final IConsensusRequest applicationRequest;

    // if this server is leader
    // it will first try to obtain applicationRequest from transaction context
    if (trx.getClientRequest() != null
        && trx.getClientRequest().getMessage() instanceof RequestMessage) {
      RequestMessage requestMessage = (RequestMessage) trx.getClientRequest().getMessage();
      applicationRequest = requestMessage.getActualRequest();
      isLeader = true;
    } else {
      applicationRequest =
          new ByteBufferConsensusRequest(
              log.getStateMachineLogEntry().getLogData().asReadOnlyByteBuffer());
    }
    final IConsensusRequest deserializedRequest =
        applicationStateMachine.deserializeRequest(applicationRequest);

    // A follower must keep applying committed log entries while read-only so it can catch up.
    // New local writes remain rejected by RatisConsensus.write().
    final boolean allowApplyWhileReadOnly = !isLeader;
    Message ret;
    waitUntilSystemAllowApply(allowApplyWhileReadOnly);
    do {
      try {
        if (!isLeader) {
          deserializedRequest.markAsGeneratedByRemoteConsensusLeader();
        }
        final TSStatus result = applicationStateMachine.write(deserializedRequest);
        if (result.getCode() == TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED.getStatusCode()
            && waitBeforeRetry()) {
          continue;
        }
        if (result.getCode() == TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode()
            && !Utils.isStopping()) {
          if (Utils.stallApply(consensusGroupType, allowApplyWhileReadOnly)) {
            if (waitUntilSystemAllowApply(allowApplyWhileReadOnly)) {
              continue;
            }
          } else if (waitBeforeRetry()) {
            continue;
          }
          ret = new ResponseMessage(result);
          break;
        }
        if ((result.getCode() == TSStatusCode.SYSTEM_READ_ONLY.getStatusCode()
                || result.getCode() == TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode())
            && Utils.stallApply(consensusGroupType, allowApplyWhileReadOnly)
            && waitUntilSystemAllowApply(allowApplyWhileReadOnly)) {
          continue;
        }
        ret = new ResponseMessage(result);
        break;
      } catch (Throwable rte) {
        logger.error(RatisMessages.STATEMACHINE_RUNTIME_EXCEPTION, rte);
        ret =
            new ResponseMessage(
                new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode())
                    .setMessage(RatisMessages.INTERNAL_ERROR_STATEMACHINE_RUNTIME_EXCEPTION + rte));
        if (!Utils.stallApply(consensusGroupType, allowApplyWhileReadOnly)
            || !waitUntilSystemAllowApply(allowApplyWhileReadOnly)) {
          break;
        }
      }
    } while (true);

    if (isLeader) {
      // only record time cost for data region in Performance Overview Dashboard
      if (consensusGroupType == TConsensusGroupType.DataRegion) {
        PERFORMANCE_OVERVIEW_METRICS.recordEngineCost(
            System.nanoTime() - writeToStateMachineStartTime);
      }
      // statistic the time of write stateMachine
      RatisMetricsManager.getInstance()
          .recordWriteStateMachineCost(
              System.nanoTime() - writeToStateMachineStartTime, consensusGroupType);
    }
    return CompletableFuture.completedFuture(ret);
  }

  /**
   * @return true if the wait completed normally, false if interrupted
   */
  boolean waitUntilSystemAllowApply(final boolean allowApplyWhileReadOnly) {
    try {
      Retriable.attemptUntilTrue(
          () -> !Utils.stallApply(consensusGroupType, allowApplyWhileReadOnly),
          TimeDuration.ONE_MINUTE,
          "waitUntilSystemAllowApply",
          logger);
      return true;
    } catch (InterruptedException e) {
      logger.warn(RatisMessages.INTERRUPTED_WAITING_SYSTEM_READY, this, e);
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * @return true if the sleep completed normally, false if interrupted
   */
  private boolean waitBeforeRetry() {
    try {
      TimeUnit.MINUTES.sleep(1);
      return true;
    } catch (InterruptedException e) {
      logger.warn(RatisMessages.INTERRUPTED_WAITING_SYSTEM_READY, this, e);
      Thread.currentThread().interrupt();
      return false;
    }
  }

  @Override
  public CompletableFuture<Message> query(Message request) {
    if (!(request instanceof RequestMessage)) {
      // return null dataset to indicate an error
      logger.error(RatisMessages.REQUEST_MESSAGE_REQUIRED, request);
      return CompletableFuture.completedFuture(new ResponseMessage(null));
    }
    RequestMessage requestMessage = (RequestMessage) request;
    DataSet result = applicationStateMachine.read(requestMessage.getActualRequest());
    return CompletableFuture.completedFuture(new ResponseMessage(result));
  }

  @Override
  public long takeSnapshot() throws IOException {
    final TermIndex lastApplied = getLastAppliedTermIndex();
    if (lastApplied.getTerm() <= 0 || lastApplied.getIndex() <= 0) {
      return RaftLog.INVALID_LOG_INDEX;
    }

    // require the application statemachine to take the latest snapshot
    final String metadata = Utils.getMetadataFromTermIndex(lastApplied);
    File snapshotTmpDir = snapshotStorage.getSnapshotTmpDir(metadata);

    // delete snapshotDir fully in case of last takeSnapshot() crashed
    FileUtils.deleteFully(snapshotTmpDir);

    snapshotTmpDir.mkdirs();
    if (!snapshotTmpDir.isDirectory()) {
      logger.error(RatisMessages.UNABLE_TO_CREATE_TEMP_SNAPSHOT_DIR, snapshotTmpDir);
      return RaftLog.INVALID_LOG_INDEX;
    }

    boolean applicationTakeSnapshotSuccess =
        applicationStateMachine.takeSnapshot(
            snapshotTmpDir, snapshotStorage.getSnapshotTmpId(metadata), metadata);
    if (!applicationTakeSnapshotSuccess) {
      deleteIncompleteSnapshot(snapshotTmpDir);
      return RaftLog.INVALID_LOG_INDEX;
    }

    File snapshotDir = snapshotStorage.getSnapshotDir(metadata);

    FileUtils.deleteFully(snapshotDir);
    try {
      Files.move(snapshotTmpDir.toPath(), snapshotDir.toPath(), StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      logger.error(RatisMessages.ATOMIC_RENAME_FAILED, this, snapshotTmpDir, snapshotDir, e);
      deleteIncompleteSnapshot(snapshotTmpDir);
      return RaftLog.INVALID_LOG_INDEX;
    }

    snapshotStorage.updateSnapshotCache();

    return lastApplied.getIndex();
  }

  private void deleteIncompleteSnapshot(File snapshotDir) throws IOException {
    // this takeSnapshot failed, clean up files and directories
    // statemachine is supposed to clear snapshotDir on failure
    try {
      Files.deleteIfExists(snapshotDir.toPath());
    } catch (IOException deleteException) {
      logger.info(RatisMessages.SNAPSHOT_DIR_INCOMPLETE_DELETING, snapshotDir.getAbsolutePath());
      try {
        FileUtils.deleteFully(snapshotDir);
      } catch (IOException cleanupException) {
        deleteException.addSuppressed(cleanupException);
        throw deleteException;
      }
    }
  }

  private void loadSnapshot(File latestSnapshotDir) throws IOException {
    snapshotStorage.updateSnapshotCache();
    if (latestSnapshotDir == null) {
      return;
    }

    // require the application statemachine to load the latest snapshot
    if (!applicationStateMachine.loadSnapshot(latestSnapshotDir)) {
      // The application state machine rejected this snapshot. Do not advance lastAppliedTermIndex:
      // claiming the snapshot as applied would let Ratis proceed as if it were installed and run on
      // incomplete data (silent data loss). Fail (re)initialization instead so the snapshot install
      // is treated as failed and can be retried.
      throw new IOException(
          String.format(
              RatisMessages.EXCEPTION_ARG_FAILED_TO_LOAD_SNAPSHOT_FROM_ARG_A12E23D7,
              this,
              latestSnapshotDir));
    }
    TermIndex snapshotTermIndex = Utils.getTermIndexFromDir(latestSnapshotDir);
    updateLastAppliedTermIndex(snapshotTermIndex.getTerm(), snapshotTermIndex.getIndex());
  }

  @Override
  public StateMachineStorage getStateMachineStorage() {
    return snapshotStorage;
  }

  @Override
  public void notifyLeaderChanged(RaftGroupMemberId groupMemberId, RaftPeerId newLeaderId) {
    leaderChangeListener.accept(groupMemberId, newLeaderId);
    applicationStateMachine
        .event()
        .notifyLeaderChanged(
            Utils.fromRaftGroupIdToConsensusGroupId(groupMemberId.getGroupId()),
            Utils.fromRaftPeerIdToNodeId(newLeaderId));
  }

  @Override
  public void notifyLeaderReady() {
    applicationStateMachine.event().notifyLeaderReady();
  }

  @Override
  public void notifyNotLeader(Collection<TransactionContext> pendingEntries) throws IOException {
    applicationStateMachine.event().notifyNotLeader();
  }

  @Override
  public void notifyConfigurationChanged(
      long term, long index, RaftConfigurationProto newRaftConfiguration) {
    applicationStateMachine
        .event()
        .notifyConfigurationChanged(
            term,
            index,
            Utils.fromRaftProtoListAndRaftGroupIdToPeers(
                newRaftConfiguration.getPeersList(), groupId));
  }
}
