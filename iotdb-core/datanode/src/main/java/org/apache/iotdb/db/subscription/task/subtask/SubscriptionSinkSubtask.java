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

package org.apache.iotdb.db.subscription.task.subtask;

import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtask;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionSetupHandler;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.event.Event;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

public class SubscriptionSinkSubtask extends PipeSinkSubtask {

  private static final Logger LOGGER = LoggerFactory.getLogger(SubscriptionSinkSubtask.class);
  private static final AtomicLong NEXT_METRIC_ID = new AtomicLong();

  private final String topicName;
  private final String consumerGroupId;

  public SubscriptionSinkSubtask(
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector,
      final String topicName,
      final String consumerGroupId) {
    super(
        null,
        taskID,
        creationTime,
        attributeSortedString,
        PipeSinkSubtask.SINK_METRIC_NAME,
        "subscription_sink_" + NEXT_METRIC_ID.getAndIncrement(),
        connectorIndex,
        inputPendingQueue,
        outputPipeConnector,
        false);
    this.topicName = topicName;
    this.consumerGroupId = consumerGroupId;
  }

  public String getTopicName() {
    return topicName;
  }

  public String getConsumerGroupId() {
    return consumerGroupId;
  }

  public UnboundedBlockingPendingQueue<Event> getInputPendingQueue() {
    return inputPendingQueue;
  }

  //////////////////////////// execution & callback ////////////////////////////

  @Override
  protected void registerCallbackHookAfterSubmit(final ListenableFuture<Boolean> future) {
    // TODO: Futures.withTimeout
    Futures.addCallback(future, this, subtaskCallbackListeningExecutor);
  }

  @Override
  public synchronized void onSuccess(final Boolean hasAtLeastOneEventProcessed) {
    isSubmitted = false;
    if (isConsensusDrivenTopic()) {
      return;
    }
    super.onSuccess(hasAtLeastOneEventProcessed);
  }

  @Override
  public synchronized void onFailure(final Throwable throwable) {
    isSubmitted = false;

    if (isConsensusDrivenTopic()) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTIONSINKSUBTASK_FOR_CONSENSUS_TOPIC_FAILED_UNEXPECTEDLY_FC41B565,
          topicName,
          throwable);
      return;
    }

    submitSelf();
  }

  @Override
  protected boolean executeOnce() {
    if (isClosed.get()) {
      return false;
    }

    if (isConsensusDrivenTopic()) {
      return false;
    }

    return SubscriptionAgent.broker().executePrefetch(consumerGroupId, topicName);
  }

  private boolean isConsensusDrivenTopic() {
    return ConsensusSubscriptionSetupHandler.isConsensusBasedTopic(
        topicName, SubscriptionAgent.consumer().isTableModel(consumerGroupId));
  }
}
