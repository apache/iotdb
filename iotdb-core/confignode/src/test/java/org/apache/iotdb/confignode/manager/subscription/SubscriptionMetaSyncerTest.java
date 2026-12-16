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
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.CommitProgressHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.ConsumerGroupHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.CreateTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.DropTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.runtime.TopicHandleMetaChangePlan;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.CommitProgressSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime.ConsumerGroupMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.topic.runtime.TopicMetaSyncProcedure;
import org.apache.iotdb.confignode.procedure.scheduler.LockQueue;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SubscriptionMetaSyncerTest {

  @Test
  public void idleClusterShouldSkipSubsequentSyncRoundsAfterInitialThreeProcedureSync() {
    final SubscriptionInfo info = new SubscriptionInfo();
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final ProcedureManager procedureManager = Mockito.mock(ProcedureManager.class);
    final SubscriptionManager subscriptionManager = new SubscriptionManager(configManager, info);

    Mockito.when(configManager.getSubscriptionManager()).thenReturn(subscriptionManager);
    Mockito.when(configManager.getProcedureManager()).thenReturn(procedureManager);

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(env.getSchedulerLock()).thenReturn(new ReentrantLock());
    Mockito.when(env.getNodeLock()).thenReturn(new LockQueue());

    Mockito.when(procedureManager.topicMetaSync())
        .thenAnswer(
            invocation -> {
              new TopicMetaSyncProcedure() {
                void runSync() {
                  this.subscriptionInfo = subscriptionManager.getSubscriptionCoordinator().lock();
                  info.handleTopicMetaChanges(
                      new TopicHandleMetaChangePlan(Collections.emptyList()));
                  setState(ProcedureState.SUCCESS);
                  releaseLock(env);
                }
              }.runSync();
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    Mockito.when(procedureManager.consumerGroupMetaSync())
        .thenAnswer(
            invocation -> {
              new ConsumerGroupMetaSyncProcedure() {
                void runSync() {
                  this.subscriptionInfo = subscriptionManager.getSubscriptionCoordinator().lock();
                  info.handleConsumerGroupMetaChanges(
                      new ConsumerGroupHandleMetaChangePlan(Collections.emptyList()));
                  setState(ProcedureState.SUCCESS);
                  releaseLock(env);
                }
              }.runSync();
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    Mockito.when(procedureManager.commitProgressSync())
        .thenAnswer(
            invocation -> {
              new CommitProgressSyncProcedure() {
                void runSync() {
                  this.subscriptionInfo = subscriptionManager.getSubscriptionCoordinator().lock();
                  info.handleCommitProgressChanges(
                      new CommitProgressHandleMetaChangePlan(Collections.emptyMap()));
                  setState(ProcedureState.SUCCESS);
                  releaseLock(env);
                }
              }.runSync();
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    final SubscriptionMetaSyncer syncer = new SubscriptionMetaSyncer(configManager);

    assertFalse(info.canSkipNextSync());

    // First round runs all 3 sync procedures and establishes a clean synced version.
    syncer.sync();
    assertTrue(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(1)).topicMetaSync();
    Mockito.verify(procedureManager, Mockito.times(1)).consumerGroupMetaSync();
    Mockito.verify(procedureManager, Mockito.times(1)).commitProgressSync();

    // Subsequent idle rounds must skip without submitting any procedures to Ratis.
    syncer.sync();
    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(1)).topicMetaSync();
    Mockito.verify(procedureManager, Mockito.times(1)).consumerGroupMetaSync();
    Mockito.verify(procedureManager, Mockito.times(1)).commitProgressSync();

    // Creating and dropping a topic bumps latestVersion, requiring one reconciliation sync round,
    // after which idle skipping resumes.
    info.createTopic(new CreateTopicPlan(new TopicMeta("t1", 1L, Collections.emptyMap())));
    assertFalse(info.canSkipNextSync());
    info.dropTopic(new DropTopicPlan("t1"));
    assertFalse(info.canSkipNextSync());

    syncer.sync();
    assertTrue(info.canSkipNextSync());
    Mockito.verify(procedureManager, Mockito.times(2)).topicMetaSync();
    Mockito.verify(procedureManager, Mockito.times(2)).consumerGroupMetaSync();
    Mockito.verify(procedureManager, Mockito.times(2)).commitProgressSync();

    syncer.sync();
    Mockito.verify(procedureManager, Mockito.times(2)).topicMetaSync();
    Mockito.verify(procedureManager, Mockito.times(2)).consumerGroupMetaSync();
    Mockito.verify(procedureManager, Mockito.times(2)).commitProgressSync();
  }
}
