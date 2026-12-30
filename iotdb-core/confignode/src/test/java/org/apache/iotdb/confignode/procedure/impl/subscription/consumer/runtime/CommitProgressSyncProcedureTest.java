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

package org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.confignode.client.async.DataNodeTransportFailureUtils;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.CommitProgressHandleMetaChangePlan;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionManager;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.scheduler.LockQueue;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressReq;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressResp;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;

import org.junit.After;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CommitProgressSyncProcedureTest {

  @Test
  public void requiredSyncShouldRejectFailedResponseBeforeConsensusWrite() throws Exception {
    assertRequiredSyncRejectsResponse(TSStatusCode.EXECUTE_STATEMENT_ERROR);
    assertRequiredSyncRejectsResponse(TSStatusCode.UNSUPPORTED_OPERATION);
  }

  private static void assertRequiredSyncRejectsResponse(final TSStatusCode statusCode)
      throws Exception {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final Map<Integer, TPullCommitProgressResp> responses = new LinkedHashMap<>();
    responses.put(2, new TPullCommitProgressResp(new TSStatus(statusCode.getStatusCode())));
    Mockito.when(env.pullCommitProgressFromDataNodes()).thenReturn(responses);

    try {
      CommitProgressSyncProcedure.syncCommitProgressFromDataNodesRequired(
          env, new SubscriptionInfo());
      fail();
    } catch (final SubscriptionException e) {
      assertTrue(e.getMessage().contains("DataNode 2"));
    }

    Mockito.verify(env, Mockito.never()).getConfigManager();
  }

  @Test
  public void requiredSyncShouldIgnoreOfflineTransportFailure() throws Exception {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final LoadManager loadManager = Mockito.mock(LoadManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    final Map<Integer, TPullCommitProgressResp> responses = new LinkedHashMap<>();
    responses.put(
        2,
        new TPullCommitProgressResp(
            DataNodeTransportFailureUtils.markTransportFailure(
                new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                    .setMessage("Connection refused"))));
    Mockito.when(env.pullCommitProgressFromDataNodes()).thenReturn(responses);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getLoadManager()).thenReturn(loadManager);
    Mockito.when(loadManager.getNodeStatus(2)).thenReturn(NodeStatus.Unknown);
    Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
    Mockito.when(consensusManager.write(Mockito.any()))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    CommitProgressSyncProcedure.syncCommitProgressFromDataNodesRequired(
        env, new SubscriptionInfo());

    Mockito.verify(consensusManager).write(Mockito.any());
  }

  @Test
  public void initialSyncShouldWaitForOfflineWriterBeforePublishingBoundary() throws Exception {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final LoadManager loadManager = Mockito.mock(LoadManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getLoadManager()).thenReturn(loadManager);
    Mockito.when(loadManager.getNodeStatus(3)).thenReturn(NodeStatus.Unknown);
    Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
    Mockito.when(consensusManager.write(Mockito.any()))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    final SubscriptionInfo info = new SubscriptionInfo();
    final Map<Integer, TPullCommitProgressResp> responses = new LinkedHashMap<>();
    responses.put(
        1,
        new TPullCommitProgressResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
            .setCommitRegionProgress(
                Collections.singletonMap(
                    "region", serialize(new RegionProgress(Collections.emptyMap())))));
    responses.put(
        3,
        new TPullCommitProgressResp(
            DataNodeTransportFailureUtils.markTransportFailure(
                new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                    .setMessage("Connection refused"))));
    Mockito.when(env.pullCommitProgressFromDataNodes(Mockito.any(TPullCommitProgressReq.class)))
        .thenReturn(responses);

    try {
      CommitProgressSyncProcedure.syncCommitProgressFromDataNodesRequired(
          env, info, "group", Collections.singleton("topic"));
      fail("A partial initial checkpoint must not be published");
    } catch (final SubscriptionException e) {
      assertTrue(e.getMessage().contains("DataNode 3"));
    }
    Mockito.verify(consensusManager, Mockito.never()).write(Mockito.any());

    final RegionProgress boundary =
        new RegionProgress(
            Collections.singletonMap(
                new WriterId("DataRegion[1]", 3), new WriterProgress(1001L, 1L)));
    responses.put(
        3,
        new TPullCommitProgressResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
            .setCommitRegionProgress(Collections.singletonMap("region", serialize(boundary))));
    CommitProgressSyncProcedure.syncCommitProgressFromDataNodesRequired(
        env, info, "group", Collections.singleton("topic"));
    final ArgumentCaptor<CommitProgressHandleMetaChangePlan> plan =
        ArgumentCaptor.forClass(CommitProgressHandleMetaChangePlan.class);
    Mockito.verify(consensusManager).write(plan.capture());
    assertEquals(
        boundary, RegionProgress.deserialize(plan.getValue().getRegionProgressMap().get("region")));
  }

  @Test
  public void bestEffortSyncShouldSkipUnsuccessfulResponses() throws Exception {
    final String progressKey = "successful_progress";
    final RegionProgress progress =
        new RegionProgress(
            Collections.singletonMap(new WriterId("DataRegion[1]", 1), new WriterProgress(200, 1)));
    final Map<Integer, TPullCommitProgressResp> responses = new LinkedHashMap<>();
    responses.put(
        1,
        new TPullCommitProgressResp(
            new TSStatus(TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode())));
    responses.put(
        2,
        new TPullCommitProgressResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
            .setCommitRegionProgress(Collections.singletonMap(progressKey, serialize(progress))));
    responses.put(
        3,
        new TPullCommitProgressResp(
            new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())));
    responses.put(4, null);
    responses.put(5, new TPullCommitProgressResp());

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    Mockito.when(env.pullCommitProgressFromDataNodesBestEffort()).thenReturn(responses);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
    Mockito.when(consensusManager.write(Mockito.any()))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    final CommitProgressSyncProcedure procedure =
        new CommitProgressSyncProcedure() {
          {
            subscriptionInfo = new AtomicReference<>(new SubscriptionInfo());
          }
        };
    procedure.executeFromOperateOnConfigNodes(env);

    final ArgumentCaptor<CommitProgressHandleMetaChangePlan> planCaptor =
        ArgumentCaptor.forClass(CommitProgressHandleMetaChangePlan.class);
    Mockito.verify(consensusManager).write(planCaptor.capture());
    assertEquals(
        progress,
        RegionProgress.deserialize(planCaptor.getValue().getRegionProgressMap().get(progressKey)));
    Mockito.verify(env, Mockito.never()).pullCommitProgressFromDataNodes();
  }

  @Test
  public void requiredSyncShouldPersistEmptyProgressAndMergeByMaximum() throws Exception {
    final String emptyProgressKey = "empty_progress";
    final String mergedProgressKey = "merged_progress";
    final WriterId firstWriter = new WriterId("DataRegion[1]", 1);
    final WriterId secondWriter = new WriterId("DataRegion[1]", 2);

    final Map<WriterId, WriterProgress> existingWriterProgress = new LinkedHashMap<>();
    existingWriterProgress.put(firstWriter, new WriterProgress(200, 1));
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    subscriptionInfo
        .getCommitProgressKeeper()
        .updateRegionProgress(
            mergedProgressKey, serialize(new RegionProgress(existingWriterProgress)));

    final Map<WriterId, WriterProgress> incomingWriterProgress = new LinkedHashMap<>();
    incomingWriterProgress.put(firstWriter, new WriterProgress(100, 2));
    incomingWriterProgress.put(secondWriter, new WriterProgress(300, 3));
    final Map<String, ByteBuffer> dataNodeProgress = new LinkedHashMap<>();
    dataNodeProgress.put(emptyProgressKey, serialize(new RegionProgress(Collections.emptyMap())));
    dataNodeProgress.put(mergedProgressKey, serialize(new RegionProgress(incomingWriterProgress)));

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    Mockito.when(env.pullCommitProgressFromDataNodes(Mockito.any(TPullCommitProgressReq.class)))
        .thenReturn(
            Collections.singletonMap(
                1,
                new TPullCommitProgressResp(
                        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
                    .setCommitRegionProgress(dataNodeProgress)));
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
    final AtomicReference<CommitProgressHandleMetaChangePlan> writtenPlan = new AtomicReference<>();
    Mockito.when(consensusManager.write(Mockito.any()))
        .thenAnswer(
            invocation -> {
              writtenPlan.set((CommitProgressHandleMetaChangePlan) invocation.getArgument(0));
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    CommitProgressSyncProcedure.syncCommitProgressFromDataNodesRequired(
        env, subscriptionInfo, "initial_group", Collections.singleton("initial_topic"));

    final ArgumentCaptor<TPullCommitProgressReq> requestCaptor =
        ArgumentCaptor.forClass(TPullCommitProgressReq.class);
    Mockito.verify(env).pullCommitProgressFromDataNodes(requestCaptor.capture());
    assertEquals("initial_group", requestCaptor.getValue().getInitialConsumerGroupId());
    assertEquals(
        Collections.singleton("initial_topic"), requestCaptor.getValue().getInitialTopicNames());

    final Map<String, ByteBuffer> persistedProgress = writtenPlan.get().getRegionProgressMap();
    assertTrue(persistedProgress.containsKey(emptyProgressKey));
    assertEquals(
        new RegionProgress(Collections.emptyMap()),
        RegionProgress.deserialize(persistedProgress.get(emptyProgressKey).slice()));

    final Map<WriterId, WriterProgress> expectedWriterProgress = new LinkedHashMap<>();
    expectedWriterProgress.put(firstWriter, new WriterProgress(200, 1));
    expectedWriterProgress.put(secondWriter, new WriterProgress(300, 3));
    assertEquals(
        new RegionProgress(expectedWriterProgress),
        RegionProgress.deserialize(persistedProgress.get(mergedProgressKey).slice()));
    Mockito.verify(env, Mockito.never()).pullCommitProgressFromDataNodesBestEffort();
  }

  @After
  public void tearDown() {
    CommitProgressSyncProcedure.setLastExecutionTimeForTest(0L);
  }

  @Test
  public void syncCompletionTrackingShouldDistinguishSkippedFailedAndCompletedRuns()
      throws Exception {
    final SubscriptionInfo info = new SubscriptionInfo();
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    final SubscriptionManager subscriptionManager = new SubscriptionManager(configManager, info);
    Mockito.when(configManager.getSubscriptionManager()).thenReturn(subscriptionManager);
    Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
    Mockito.when(consensusManager.write(Mockito.any(CommitProgressHandleMetaChangePlan.class)))
        .thenAnswer(invocation -> info.handleCommitProgressChanges(invocation.getArgument(0)));

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(env.getSchedulerLock()).thenReturn(new ReentrantLock());
    Mockito.when(env.getNodeLock()).thenReturn(new LockQueue());
    Mockito.when(env.pullCommitProgressFromDataNodesBestEffort())
        .thenReturn(Collections.emptyMap());

    // 1. Throttled / skipped run: executor marks NO_MORE_STATE as SUCCESS, but syncCompleted stays
    // false.
    CommitProgressSyncProcedure.setLastExecutionTimeForTest(System.currentTimeMillis());
    final CommitProgressSyncProcedure skippedProc =
        new CommitProgressSyncProcedure() {
          CommitProgressSyncProcedure runSkipped() {
            acquireLock(env);
            setState(ProcedureState.SUCCESS);
            releaseLock(env);
            return this;
          }
        }.runSkipped();
    assertFalse(skippedProc.isSyncCompleted());
    assertFalse(info.canSkipNextSync());

    // 2. Failed run: syncCompleted stays false and lastSyncedVersion is untouched.
    CommitProgressSyncProcedure.setLastExecutionTimeForTest(0L);
    final CommitProgressSyncProcedure failedProc =
        new CommitProgressSyncProcedure() {
          CommitProgressSyncProcedure runFailedLifecycle() {
            acquireLock(env);
            executeFromValidate(env);
            info.handleCommitProgressChanges(
                new CommitProgressHandleMetaChangePlan(Collections.emptyMap()));
            setFailure(new ProcedureException("failed"));
            releaseLock(env);
            return this;
          }
        }.runFailedLifecycle();
    assertFalse(failedProc.isSyncCompleted());
    assertFalse(info.canSkipNextSync());

    // 3. Completed run: syncCompleted becomes true with recorded versions, while releaseLock itself
    // does not unilaterally mark the whole SubscriptionInfo synced without the preceding stages.
    CommitProgressSyncProcedure.setLastExecutionTimeForTest(0L);
    final long versionBefore = info.getLatestVersion();
    final CommitProgressSyncProcedure succeededProc =
        new CommitProgressSyncProcedure() {
          CommitProgressSyncProcedure runSucceededLifecycle() throws Exception {
            acquireLock(env);
            executeFromValidate(env);
            executeFromOperateOnConfigNodes(env);
            executeFromOperateOnDataNodes(env);
            setState(ProcedureState.SUCCESS);
            releaseLock(env);
            return this;
          }
        }.runSucceededLifecycle();
    assertTrue(succeededProc.isSyncCompleted());
    assertEquals(versionBefore, succeededProc.getVersionBeforeSync());
    assertEquals(versionBefore + 1, succeededProc.getVersionAfterSync());
    assertFalse(info.canSkipNextSync());
  }

  private static ByteBuffer serialize(final RegionProgress regionProgress) throws Exception {
    try (final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        final DataOutputStream dos = new DataOutputStream(baos)) {
      regionProgress.serialize(dos);
      dos.flush();
      return ByteBuffer.wrap(baos.toByteArray()).asReadOnlyBuffer();
    }
  }
}
