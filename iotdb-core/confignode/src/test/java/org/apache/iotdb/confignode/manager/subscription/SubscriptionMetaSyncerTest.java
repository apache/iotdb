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

package org.apache.iotdb.confignode.manager.subscription;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.client.async.DataNodeTransportFailureUtils;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.CommitProgressHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.ConsumerGroupHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.CreateTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.DropTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.runtime.TopicHandleMetaChangePlan;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.load.subscriber.NodeStatisticsChangeEvent;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.task.PipeTaskCoordinator;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.subscription.AbstractOperateSubscriptionProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.CommitProgressSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.ConsumerGroupMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.DropTopicProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.runtime.TopicMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.scheduler.LockQueue;
import org.apache.iotdb.confignode.procedure.state.ProcedureLockState;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.db.subscription.agent.SubscriptionTopicAgent;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaRespExceptionMessage;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SubscriptionMetaSyncerTest {

  @Before
  public void setUp() {
    resetSyncThrottleTimestamps();
  }

  @After
  public void tearDown() {
    resetSyncThrottleTimestamps();
  }

  private static void resetSyncThrottleTimestamps() {
    TopicMetaSyncProcedure.setLastExecutionTimeForTest(0L);
    ConsumerGroupMetaSyncProcedure.setLastExecutionTimeForTest(0L);
    CommitProgressSyncProcedure.setLastExecutionTimeForTest(0L);
  }

  @Test
  public void idleClusterShouldSkipSubsequentSyncRoundsAfterInitialThreeProcedureSync()
      throws Exception {
    final TestHarness harness = new TestHarness();
    final SubscriptionInfo info = harness.info;
    final ProcedureManager procedureManager = harness.procedureManager;
    final SubscriptionMetaSyncer syncer = new SubscriptionMetaSyncer(harness.configManager);

    assertFalse(info.canSkipNextSync());

    // First round runs all 3 sync procedures and establishes a clean synced version.
    syncer.sync();
    assertTrue(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(1))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .consumerGroupMetaSync(Mockito.any(ConsumerGroupMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class));

    // Subsequent idle rounds must skip without submitting any procedures to Ratis.
    syncer.sync();
    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(1))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .consumerGroupMetaSync(Mockito.any(ConsumerGroupMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class));

    // Creating and dropping a topic bumps latestVersion, requiring one reconciliation sync round,
    // after which idle skipping resumes.
    info.createTopic(new CreateTopicPlan(new TopicMeta("t1", 1L, Collections.emptyMap())));
    assertFalse(info.canSkipNextSync());
    info.dropTopic(new DropTopicPlan("t1"));
    assertFalse(info.canSkipNextSync());

    resetSyncThrottleTimestamps();
    syncer.sync();
    assertTrue(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(2))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(2))
        .consumerGroupMetaSync(Mockito.any(ConsumerGroupMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(2))
        .commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class));

    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(2))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(2))
        .consumerGroupMetaSync(Mockito.any(ConsumerGroupMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(2))
        .commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class));
  }

  @Test
  public void skippedFirstStageOrInterveningMutationShouldNotMarkRoundClean() throws Exception {
    final TestHarness harness = new TestHarness();
    final SubscriptionInfo info = harness.info;
    final ProcedureManager procedureManager = harness.procedureManager;
    final SubscriptionMetaSyncer syncer = new SubscriptionMetaSyncer(harness.configManager);

    // 1. Throttle TopicMetaSyncProcedure so acquireLock leaves subscriptionInfo == null and
    // executeFromState returns NO_MORE_STATE (which ProcedureExecutor reports as SUCCESS), while
    // ConsumerGroupMetaSyncProcedure and CommitProgressSyncProcedure run and succeed.
    TopicMetaSyncProcedure.setLastExecutionTimeForTest(System.currentTimeMillis());
    syncer.sync();
    assertFalse(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(1))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .consumerGroupMetaSync(Mockito.any(ConsumerGroupMetaSyncProcedure.class));
    Mockito.verify(procedureManager, Mockito.times(1))
        .commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class));

    // 2. Next round is NOT skipped. Inject an intervening topic create+drop right after
    // TopicMetaSyncProcedure releases its lock so SubscriptionInfo is empty again by the end of the
    // round, yet TopicMetaSyncProcedure never pushed that intervening change.
    resetSyncThrottleTimestamps();
    harness.afterTopicSyncHook.set(
        () -> {
          info.createTopic(new CreateTopicPlan(new TopicMeta("t_gap", 1L, Collections.emptyMap())));
          info.dropTopic(new DropTopicPlan("t_gap"));
        });
    syncer.sync();
    harness.afterTopicSyncHook.set(null);
    assertFalse(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(2))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));

    // 3. If CommitProgressSyncProcedure fails, the round must not be marked clean either.
    resetSyncThrottleTimestamps();
    harness.failCommitProgressSync.set(true);
    syncer.sync();
    harness.failCommitProgressSync.set(false);
    assertFalse(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(3))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));

    // 4. Once a clean uninterrupted round completes all three stages, idle skipping takes effect.
    resetSyncThrottleTimestamps();
    syncer.sync();
    assertTrue(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(4))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));

    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(4))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
  }

  @Test
  public void reconnectedSameDataNodeProcessShouldRemoveDroppedTopicAfterOfflineIdleSkip()
      throws Exception {
    final TestHarness harness = new TestHarness();
    final SubscriptionInfo info = harness.info;
    final ProcedureManager procedureManager = harness.procedureManager;
    final SubscriptionMetaSyncer syncer = new SubscriptionMetaSyncer(harness.configManager);

    // Same SubscriptionTopicAgent instances across the entire test (simulating live DataNode JVMs
    // without restarting across the disconnect).
    final SubscriptionTopicAgent dn1TopicAgent = new SubscriptionTopicAgent();
    final SubscriptionTopicAgent dn2TopicAgent = new SubscriptionTopicAgent();
    final AtomicBoolean dn1Connected = new AtomicBoolean(true);

    Mockito.when(harness.loadManager.getNodeStatus(1))
        .thenAnswer(invocation -> dn1Connected.get() ? NodeStatus.Running : NodeStatus.Unknown);
    Mockito.when(harness.loadManager.getNodeStatus(2)).thenReturn(NodeStatus.Running);

    Mockito.when(harness.env.pushAllTopicMetaToDataNodesBestEffort(Mockito.anyList()))
        .thenAnswer(
            invocation -> {
              final List<ByteBuffer> serializedTopics = invocation.getArgument(0);
              final Map<Integer, TPushTopicMetaResp> responses = new HashMap<>();
              responses.put(
                  1,
                  dn1Connected.get()
                      ? applyFullTopicPush(dn1TopicAgent, serializedTopics)
                      : new TPushTopicMetaResp(
                          topicTransportFailureStatus("DN1 connection refused")));
              responses.put(2, applyFullTopicPush(dn2TopicAgent, serializedTopics));
              return responses;
            });

    Mockito.when(
            harness.env.dropSingleTopicMetaFromDataNodes(Mockito.anyString(), Mockito.anyBoolean()))
        .thenAnswer(
            invocation -> {
              final String topicName = invocation.getArgument(0);
              final boolean isTableModel = invocation.getArgument(1);
              final Map<Integer, TPushTopicMetaResp> responses = new HashMap<>();
              if (dn1Connected.get()) {
                final TPushTopicMetaRespExceptionMessage err =
                    dn1TopicAgent.handleDropTopic(topicName, isTableModel);
                responses.put(1, toTopicResp(err));
              } else {
                responses.put(
                    1,
                    new TPushTopicMetaResp(topicTransportFailureStatus("DN1 connection refused")));
              }
              final TPushTopicMetaRespExceptionMessage dn2Err =
                  dn2TopicAgent.handleDropTopic(topicName, isTableModel);
              responses.put(2, toTopicResp(dn2Err));
              return responses;
            });

    Mockito.when(harness.env.pushAllConsumerGroupMetaToDataNodesBestEffort(Mockito.anyList()))
        .thenAnswer(
            invocation -> {
              final Map<Integer, TPushConsumerGroupMetaResp> responses = new HashMap<>();
              responses.put(
                  1,
                  dn1Connected.get()
                      ? new TPushConsumerGroupMetaResp(
                          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
                      : new TPushConsumerGroupMetaResp(
                          consumerTransportFailureStatus("DN1 connection refused")));
              responses.put(
                  2,
                  new TPushConsumerGroupMetaResp(
                      new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode())));
              return responses;
            });

    // Seed topic "t1" on ConfigNode and both live DataNode agents.
    final TopicMeta topicMeta = new TopicMeta("t1", 1L, Collections.emptyMap());
    info.createTopic(new CreateTopicPlan(topicMeta));
    assertEquals(null, dn1TopicAgent.handleSingleTopicMetaChanges(topicMeta.deepCopy()));
    assertEquals(null, dn2TopicAgent.handleSingleTopicMetaChanges(topicMeta.deepCopy()));
    assertTrue(dn1TopicAgent.isTopicExisted("t1"));
    assertTrue(dn2TopicAgent.isTopicExisted("t1"));

    // Disconnect DN1 (its process stays alive with "t1" in dn1TopicAgent).
    dn1Connected.set(false);
    harness
        .subscriptionManager
        .getSubscriptionRuntimeCoordinator()
        .handleNodeStatisticsChange(nodeEvent(1, NodeStatus.Running, NodeStatus.Unknown));

    // Drop the last topic while DN1 is Unknown. DropTopicProcedure filters DN1's transport failure.
    final DropTopicProcedure dropProc = new DropTopicProcedure("t1", false);
    harness.runProcedureLifecycle(dropProc);
    assertFalse(info.isTopicExisted("t1", false));
    assertFalse(dn2TopicAgent.isTopicExisted("t1"));
    assertTrue(dn1TopicAgent.isTopicExisted("t1"));

    // Run one sync round while DN1 is still Unknown: sync succeeds by filtering DN1's transport
    // failure, and records DN1's missed delivery.
    resetSyncThrottleTimestamps();
    syncer.sync();
    assertTrue(dn1TopicAgent.isTopicExisted("t1"));
    Mockito.verify(procedureManager, Mockito.times(1))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));

    // While DN1 stays offline, subsequent sync ticks MUST skip so an offline node does not force
    // periodic Raft writes.
    resetSyncThrottleTimestamps();
    syncer.sync();
    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(1))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    assertTrue(dn1TopicAgent.isTopicExisted("t1"));

    // Reconnect the same DN1 process (Unknown -> Running) with zero topics remaining on CN.
    dn1Connected.set(true);
    harness
        .subscriptionManager
        .getSubscriptionRuntimeCoordinator()
        .handleNodeStatisticsChange(nodeEvent(1, NodeStatus.Unknown, NodeStatus.Running));
    assertFalse(harness.subscriptionManager.getSubscriptionCoordinator().canSkipNextSync());

    // The next sync tick must NOT skip: it pushes the empty snapshot to dn1TopicAgent and removes
    // the stale dropped topic "t1".
    resetSyncThrottleTimestamps();
    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(2))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
    assertFalse(dn1TopicAgent.isTopicExisted("t1"));

    // Once DN1 has received the full empty snapshot, idle skipping resumes on subsequent ticks.
    resetSyncThrottleTimestamps();
    assertTrue(harness.subscriptionManager.getSubscriptionCoordinator().canSkipNextSync());
    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(2))
        .topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class));
  }

  private static TPushTopicMetaResp applyFullTopicPush(
      final SubscriptionTopicAgent agent, final List<ByteBuffer> serializedTopics) {
    final List<TopicMeta> topics = new ArrayList<>(serializedTopics.size());
    for (final ByteBuffer buffer : serializedTopics) {
      topics.add(TopicMeta.deserialize(buffer.slice()));
    }
    return toTopicResp(agent.handleTopicMetaChanges(topics));
  }

  private static TPushTopicMetaResp toTopicResp(final TPushTopicMetaRespExceptionMessage err) {
    return err == null
        ? new TPushTopicMetaResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
        : new TPushTopicMetaResp(new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()))
            .setExceptionMessages(Collections.singletonList(err));
  }

  private static TSStatus topicTransportFailureStatus(final String message) {
    return DataNodeTransportFailureUtils.markTransportFailure(
        new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()).setMessage(message));
  }

  private static TSStatus consumerTransportFailureStatus(final String message) {
    return DataNodeTransportFailureUtils.markTransportFailure(
        new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()).setMessage(message));
  }

  private static NodeStatisticsChangeEvent nodeEvent(
      final int nodeId, final NodeStatus oldStatus, final NodeStatus newStatus) {
    return new NodeStatisticsChangeEvent(
        Collections.singletonMap(
            nodeId, new Pair<>(new NodeStatistics(oldStatus), new NodeStatistics(newStatus))));
  }

  private static final class TestHarness {
    final SubscriptionInfo info = new SubscriptionInfo();
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final ConsensusManager consensusManager = Mockito.mock(ConsensusManager.class);
    final LoadManager loadManager = Mockito.mock(LoadManager.class);
    final ProcedureManager procedureManager = Mockito.mock(ProcedureManager.class);
    final PipeManager pipeManager = Mockito.mock(PipeManager.class);
    final PipeTaskCoordinator pipeTaskCoordinator = Mockito.mock(PipeTaskCoordinator.class);
    final SubscriptionManager subscriptionManager = new SubscriptionManager(configManager, info);
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final AtomicReference<Runnable> afterTopicSyncHook = new AtomicReference<>();
    final AtomicBoolean failCommitProgressSync = new AtomicBoolean(false);

    TestHarness() throws Exception {
      Mockito.when(configManager.getSubscriptionManager()).thenReturn(subscriptionManager);
      Mockito.when(configManager.getProcedureManager()).thenReturn(procedureManager);
      Mockito.when(configManager.getConsensusManager()).thenReturn(consensusManager);
      Mockito.when(configManager.getLoadManager()).thenReturn(loadManager);
      Mockito.when(configManager.getPipeManager()).thenReturn(pipeManager);
      Mockito.when(pipeManager.getPipeTaskCoordinator()).thenReturn(pipeTaskCoordinator);
      Mockito.when(pipeTaskCoordinator.lock())
          .thenAnswer(inv -> new AtomicReference<>(pipeTaskInfo));

      Mockito.when(env.getConfigManager()).thenReturn(configManager);
      Mockito.when(env.getSchedulerLock()).thenReturn(new ReentrantLock());
      Mockito.when(env.getNodeLock()).thenReturn(new LockQueue());
      Mockito.when(env.pushAllTopicMetaToDataNodesBestEffort(Mockito.anyList()))
          .thenReturn(Collections.emptyMap());
      Mockito.when(env.pushAllConsumerGroupMetaToDataNodesBestEffort(Mockito.anyList()))
          .thenReturn(Collections.emptyMap());
      Mockito.when(env.pullCommitProgressFromDataNodesBestEffort())
          .thenReturn(Collections.emptyMap());

      Mockito.when(consensusManager.write(Mockito.any(ConfigPhysicalPlan.class)))
          .thenAnswer(
              invocation -> {
                final ConfigPhysicalPlan plan = invocation.getArgument(0);
                if (plan instanceof TopicHandleMetaChangePlan) {
                  return info.handleTopicMetaChanges((TopicHandleMetaChangePlan) plan);
                }
                if (plan instanceof ConsumerGroupHandleMetaChangePlan) {
                  return info.handleConsumerGroupMetaChanges(
                      (ConsumerGroupHandleMetaChangePlan) plan);
                }
                if (plan instanceof CommitProgressHandleMetaChangePlan) {
                  return info.handleCommitProgressChanges(
                      (CommitProgressHandleMetaChangePlan) plan);
                }
                if (plan instanceof CreateTopicPlan) {
                  return info.createTopic((CreateTopicPlan) plan);
                }
                if (plan instanceof DropTopicPlan) {
                  return info.dropTopic((DropTopicPlan) plan);
                }
                return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              });

      Mockito.when(procedureManager.topicMetaSync(Mockito.any(TopicMetaSyncProcedure.class)))
          .thenAnswer(
              invocation -> {
                final TopicMetaSyncProcedure proc = invocation.getArgument(0);
                final TSStatus status = runProcedureLifecycle(proc);
                final Runnable hook = afterTopicSyncHook.get();
                if (hook != null) {
                  hook.run();
                }
                return status;
              });

      Mockito.when(
              procedureManager.consumerGroupMetaSync(
                  Mockito.any(ConsumerGroupMetaSyncProcedure.class)))
          .thenAnswer(
              invocation ->
                  runProcedureLifecycle(
                      (ConsumerGroupMetaSyncProcedure) invocation.getArgument(0)));

      Mockito.when(
              procedureManager.commitProgressSync(Mockito.any(CommitProgressSyncProcedure.class)))
          .thenAnswer(
              invocation -> {
                if (failCommitProgressSync.get()) {
                  return new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
                      .setMessage("commit progress sync failed");
                }
                return runProcedureLifecycle(
                    (CommitProgressSyncProcedure) invocation.getArgument(0));
              });
    }

    TSStatus runProcedureLifecycle(final AbstractOperateSubscriptionProcedure proc)
        throws Exception {
      final Method acquireLock = Procedure.class.getDeclaredMethod("acquireLock", Object.class);
      acquireLock.setAccessible(true);
      final Method doExecute = Procedure.class.getDeclaredMethod("doExecute", Object.class);
      doExecute.setAccessible(true);
      final Method releaseLock = Procedure.class.getDeclaredMethod("releaseLock", Object.class);
      releaseLock.setAccessible(true);

      final Method setState = Procedure.class.getDeclaredMethod("setState", ProcedureState.class);
      setState.setAccessible(true);

      final ProcedureLockState lockState = (ProcedureLockState) acquireLock.invoke(proc, env);
      assertEquals(ProcedureLockState.LOCK_ACQUIRED, lockState);
      try {
        while (true) {
          final Procedure<?>[] subprocs = (Procedure<?>[]) doExecute.invoke(proc, env);
          if (proc.isFailed()) {
            return new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                .setMessage(proc.getException().getMessage());
          }
          if (subprocs == null || subprocs.length == 0) {
            setState.invoke(proc, ProcedureState.SUCCESS);
            return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
          }
        }
      } finally {
        releaseLock.invoke(proc, env);
      }
    }
  }
}
