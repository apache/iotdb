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
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.ConsumerGroupHandleMetaChangePlan;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionCoordinator;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.subscription.AbstractOperateSubscriptionProcedure;
import org.apache.iotdb.confignode.procedure.impl.subscription.SubscriptionOperation;
import org.apache.iotdb.confignode.procedure.state.ProcedureLockState;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaResp;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class ConsumerGroupMetaSyncProcedure extends AbstractOperateSubscriptionProcedure {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(ConsumerGroupMetaSyncProcedure.class);

  private static final long MIN_EXECUTION_INTERVAL_MS =
      TimeUnit.MINUTES.toMillis(
              SubscriptionConfig.getInstance().getSubscriptionMetaSyncerSyncIntervalMinutes())
          / 2;
  // No need to serialize this field
  private static final AtomicLong LAST_EXECUTION_TIME = new AtomicLong(0);

  private transient boolean syncCompleted = false;
  private transient long versionBeforeSync = -1L;
  private transient long versionAfterSync = -1L;

  public ConsumerGroupMetaSyncProcedure() {
    super();
  }

  public boolean isSyncCompleted() {
    return syncCompleted;
  }

  public long getVersionBeforeSync() {
    return versionBeforeSync;
  }

  public long getVersionAfterSync() {
    return versionAfterSync;
  }

  @TestOnly
  public static void setLastExecutionTimeForTest(final long lastExecutionTime) {
    LAST_EXECUTION_TIME.set(lastExecutionTime);
  }

  @Override
  protected AtomicReference<SubscriptionInfo> acquireLockInternal(
      ConfigNodeProcedureEnv configNodeProcedureEnv) {
    return configNodeProcedureEnv
        .getConfigManager()
        .getSubscriptionManager()
        .getSubscriptionCoordinator()
        .tryLock();
  }

  @Override
  protected ProcedureLockState acquireLock(ConfigNodeProcedureEnv configNodeProcedureEnv) {
    // Skip the procedure if the last execution time is within the minimum execution interval.
    // Often used to prevent the procedure from being executed too frequently when system reboot.
    if (System.currentTimeMillis() - LAST_EXECUTION_TIME.get() < MIN_EXECUTION_INTERVAL_MS) {
      // Skip by setting the subscriptionInfo to null
      subscriptionInfo = null;
      LOGGER.info(
          ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_ACQUIRELOCK_SKIP_THE_PROCEDURE_DUE_TO,
          LAST_EXECUTION_TIME.get());
      return ProcedureLockState.LOCK_ACQUIRED;
    }

    return super.acquireLock(configNodeProcedureEnv);
  }

  @Override
  protected SubscriptionOperation getOperation() {
    return SubscriptionOperation.SYNC_CONSUMER_GROUP_META;
  }

  @Override
  public boolean executeFromValidate(ConfigNodeProcedureEnv env) {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_EXECUTEFROMVALIDATE);

    if (versionBeforeSync < 0) {
      versionBeforeSync = subscriptionInfo.get().getLatestVersion();
    }
    LAST_EXECUTION_TIME.set(System.currentTimeMillis());
    return true;
  }

  @Override
  public void executeFromOperateOnConfigNodes(ConfigNodeProcedureEnv env)
      throws SubscriptionException {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_EXECUTEFROMOPERATEONCONFIGNODES);

    final List<ConsumerGroupMeta> consumerGroupMetaList =
        new ArrayList<>(subscriptionInfo.get().getAllConsumerGroupMeta());

    TSStatus response;
    try {
      response =
          env.getConfigManager()
              .getConsensusManager()
              .write(new ConsumerGroupHandleMetaChangePlan(consumerGroupMetaList));
    } catch (ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      response = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      response.setMessage(e.getMessage());
    }
    if (response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new SubscriptionException(response.getMessage());
    }
  }

  @Override
  public void executeFromOperateOnDataNodes(ConfigNodeProcedureEnv env)
      throws SubscriptionException, IOException {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_EXECUTEFROMOPERATEONDATANODES);

    final Map<Integer, TPushConsumerGroupMetaResp> rawRespMap =
        pushConsumerGroupMetaToDataNodesBestEffort(env);
    final SubscriptionCoordinator coordinator = getSubscriptionCoordinatorOrNull(env);
    final Set<Integer> offlineFilteredDataNodeIds = new HashSet<>();
    final Map<Integer, TPushConsumerGroupMetaResp> respMap = new HashMap<>(rawRespMap);
    respMap
        .entrySet()
        .removeIf(
            entry -> {
              final boolean filtered =
                  isOfflineDataNodeTransportFailure(
                      env,
                      entry.getKey(),
                      entry.getValue().getStatus(),
                      TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode(),
                      entry.getValue().isSetExceptionMessages()
                          && !entry.getValue().getExceptionMessages().isEmpty());
              if (filtered) {
                offlineFilteredDataNodeIds.add(entry.getKey());
                if (coordinator != null) {
                  coordinator.recordMissedMetadataPush(entry.getKey());
                }
              }
              return filtered;
            });
    if (pushConsumerGroupMetaHasException(respMap)) {
      throw new SubscriptionException(
          String.format(
              ProcedureMessages.FAILED_TO_PUSH_CONSUMER_GROUP_META_TO_DATANODES_DETAILS, respMap));
    }
    if (coordinator != null) {
      coordinator.recordFullConsumerGroupMetaPushResult(rawRespMap, offlineFilteredDataNodeIds);
    }
    versionAfterSync = subscriptionInfo.get().getLatestVersion();
    syncCompleted = true;
  }

  @Override
  public void rollbackFromValidate(ConfigNodeProcedureEnv env) {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_ROLLBACKFROMVALIDATE);

    // Do nothing
  }

  @Override
  public void rollbackFromOperateOnConfigNodes(ConfigNodeProcedureEnv env) {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_ROLLBACKFROMOPERATEONCONFIGNODES);

    // Do nothing
  }

  @Override
  public void rollbackFromOperateOnDataNodes(ConfigNodeProcedureEnv env) {
    LOGGER.info(ProcedureMessages.CONSUMERGROUPMETASYNCPROCEDURE_ROLLBACKFROMOPERATEONDATANODES);

    // Do nothing
  }

  @Override
  public void serialize(DataOutputStream stream) throws IOException {
    stream.writeShort(ProcedureType.CONSUMER_GROUP_META_SYNC_PROCEDURE.getTypeCode());
    super.serialize(stream);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof ConsumerGroupMetaSyncProcedure;
  }

  @Override
  public int hashCode() {
    return 0;
  }
}
