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

package org.apache.iotdb.db.subscription.receiver;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.confignode.rpc.thrift.TCloseConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowDataNodesResp;
import org.apache.iotdb.confignode.rpc.thrift.TSubscribeReq;
import org.apache.iotdb.confignode.rpc.thrift.TUnsubscribeReq;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.subscription.broker.SubscriptionPrefetchingQueue;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionSetupHandler;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.metric.ConsensusSubscriptionPrefetchingQueueMetrics;
import org.apache.iotdb.db.subscription.metric.SubscriptionPrefetchingQueueMetrics;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.ConsumerConfig;
import org.apache.iotdb.rpc.subscription.config.ConsumerConstant;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionPayloadExceedException;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionPipeTimeoutException;
import org.apache.iotdb.rpc.subscription.payload.poll.PollFilePayload;
import org.apache.iotdb.rpc.subscription.payload.poll.PollPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.PollTabletsPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollRequest;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollRequestType;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponse;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponseType;
import org.apache.iotdb.rpc.subscription.payload.poll.TopicProgress;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeCloseReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeCommitReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeHandshakeReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribePollReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeRequestType;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeRequestVersion;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeSliceReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeSliceReqHandler;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeSubscribeReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeUnsubscribeReq;
import org.apache.iotdb.rpc.subscription.payload.request.SubscriptionHeartbeatReq;
import org.apache.iotdb.rpc.subscription.payload.request.SubscriptionSeekReq;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeCloseResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeCommitResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeHandshakeResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeHeartbeatResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribePollResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeResponseType;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeResponseVersion;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeSeekResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeSubscribeResp;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeUnsubscribeResp;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeReq;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeResp;
import org.apache.iotdb.session.subscription.util.PollTimer;

import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class SubscriptionReceiverV1 implements SubscriptionReceiver {

  private static final Logger LOGGER = LoggerFactory.getLogger(SubscriptionReceiverV1.class);

  private static final double POLL_PAYLOAD_SIZE_EXCEED_THRESHOLD = 0.9;
  private static final long HEARTBEAT_TIMEOUT_MULTIPLIER = 3L;
  private static final long MAX_REASSEMBLED_REQUEST_BODY_SIZE = 256L * 1024 * 1024;
  private static final int MAX_REASSEMBLED_REQUEST_FRAME_COUNT = 4;

  private static final IClientManager<ConfigRegionId, ConfigNodeClient> CONFIG_NODE_CLIENT_MANAGER =
      ConfigNodeClientManager.getInstance();

  private static final TPipeSubscribeResp SUBSCRIPTION_MISSING_CONSUMER_RESP =
      new TPipeSubscribeResp(
          RpcUtils.getStatus(
              TSStatusCode.SUBSCRIPTION_MISSING_CONSUMER,
              DataNodePipeMessages.MESSAGE_MISSING_CONSUMER_CONFIG_PLEASE_HANDSHAKE_FIRST_CE588329),
          PipeSubscribeResponseVersion.VERSION_1.getVersion(),
          PipeSubscribeResponseType.ACK.getType());

  private static final TPipeSubscribeResp SUBSCRIPTION_CONSUMER_FENCED_RESP =
      new TPipeSubscribeResp(
          RpcUtils.getStatus(
              TSStatusCode.SUBSCRIPTION_CONSUMER_FENCED,
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_CONSUMER_CONNECTION_WAS_FENCED_BECAUSE_A_NEWER_CONNECTION_WITH_THE_SAME_CONSUMER_ID_AND_CONSUMER_GROUP_ID_COMPLETED_THE_HANDSHAKE_THIS_CONSUMER_INSTANCE_CANNOT_BE_REUSED_CREATE_A_NEW_CONSUMER_INSTANCE_TO_RECONNECT_B0C2CCBE),
          PipeSubscribeResponseVersion.VERSION_1.getVersion(),
          PipeSubscribeResponseType.ACK.getType());

  private static final TPipeSubscribeResp SUBSCRIPTION_CONNECTION_REPLACED_RESP =
      new TPipeSubscribeResp(
          RpcUtils.getStatus(
              TSStatusCode.SUBSCRIPTION_CONNECTION_REPLACED,
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_CONNECTION_WAS_REPLACED_BY_A_RECONNECTION_FROM_THE_SAME_CONSUMER_INSTANCE_RETRY_ON_THE_CURRENT_CONNECTION_687C78B4),
          PipeSubscribeResponseVersion.VERSION_1.getVersion(),
          PipeSubscribeResponseType.ACK.getType());

  private static final TPipeSubscribeResp SUBSCRIPTION_SLICE_ACK_RESP =
      new TPipeSubscribeResp(
          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
          PipeSubscribeResponseVersion.VERSION_1.getVersion(),
          PipeSubscribeResponseType.ACK.getType());

  private static final AtomicLong NODE_RETIREMENT_VERSION = new AtomicLong();

  private final IClientManager<ConfigRegionId, ConfigNodeClient> subscriptionClientManager;

  private final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal = new ThreadLocal<>();
  private final ThreadLocal<PollTimer> pollTimerThreadLocal = new ThreadLocal<>();
  private volatile String authenticatedUsername;
  private volatile ConsumerConfig sharedConsumerConfig;
  private volatile boolean consumerInvalidated;
  private volatile boolean consumerFenced;
  private volatile boolean connectionReplaced;
  private volatile long lastActivityTimeMs = System.currentTimeMillis();
  private final AtomicLong inFlightRequestCount = new AtomicLong(0);
  private final int maxReassembledRequestBodySize = getMaxReassembledRequestBodySize();
  private final PipeSubscribeSliceReqHandler sliceReqHandler =
      new PipeSubscribeSliceReqHandler(maxReassembledRequestBodySize);
  private long consumerStateVersion;
  private boolean connectionExited;
  private boolean timeoutCleanupSuspended;
  private long observedNodeRetirementVersion = NODE_RETIREMENT_VERSION.get();

  public SubscriptionReceiverV1() {
    this(CONFIG_NODE_CLIENT_MANAGER);
  }

  SubscriptionReceiverV1(
      final IClientManager<ConfigRegionId, ConfigNodeClient> subscriptionClientManager) {
    this.subscriptionClientManager = subscriptionClientManager;
  }

  @Override
  public final TPipeSubscribeResp handle(final TPipeSubscribeReq req) {
    final short reqType = req.getType();
    if (PipeSubscribeRequestType.SLICE.getType() != reqType) {
      sliceReqHandler.clear();
    }
    final boolean isObsoleteRequest = beforeHandle(reqType);
    try {
      if (isObsoleteRequest) {
        return consumerFenced
            ? SUBSCRIPTION_CONSUMER_FENCED_RESP
            : SUBSCRIPTION_CONNECTION_REPLACED_RESP;
      }
      if (PipeSubscribeRequestType.isValidatedRequestType(reqType)) {
        switch (PipeSubscribeRequestType.valueOf(reqType)) {
          case HANDSHAKE:
            return handlePipeSubscribeHandshake(
                PipeSubscribeHandshakeReq.fromTPipeSubscribeReq(req));
          case HEARTBEAT:
            return handleSubscriptionHeartbeat(SubscriptionHeartbeatReq.fromThriftReq(req));
          case SUBSCRIBE:
            return handlePipeSubscribeSubscribe(
                PipeSubscribeSubscribeReq.fromTPipeSubscribeReq(req));
          case UNSUBSCRIBE:
            return handlePipeSubscribeUnsubscribe(
                PipeSubscribeUnsubscribeReq.fromTPipeSubscribeReq(req));
          case POLL:
            return handlePipeSubscribePoll(PipeSubscribePollReq.fromTPipeSubscribeReq(req));
          case COMMIT:
            return handlePipeSubscribeCommit(PipeSubscribeCommitReq.fromTPipeSubscribeReq(req));
          case CLOSE:
            return handlePipeSubscribeClose(PipeSubscribeCloseReq.fromTPipeSubscribeReq(req));
          case SEEK:
            return handleSubscriptionSeek(SubscriptionSeekReq.fromThriftReq(req));
          case SLICE:
            return handlePipeSubscribeSlice(req);
          default:
            break;
        }
      }

      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.SUBSCRIPTION_TYPE_ERROR,
              String.format(
                  DataNodePipeMessages.MESSAGE_UNKNOWN_PIPESUBSCRIBEREQUESTTYPE_ARG_7EBB93F8,
                  reqType));
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_UNKNOWN_REQUEST_TYPE, status);
      return new TPipeSubscribeResp(
          status,
          PipeSubscribeResponseVersion.VERSION_1.getVersion(),
          PipeSubscribeResponseType.ACK.getType());
    } finally {
      inFlightRequestCount.decrementAndGet();
    }
  }

  @Override
  public PipeSubscribeRequestVersion getVersion() {
    return PipeSubscribeRequestVersion.VERSION_1;
  }

  @Override
  public void setAuthenticatedUsername(final String username) {
    authenticatedUsername = username;
  }

  @Override
  public String getConsumerId() {
    final ConsumerConfig consumerConfig = sharedConsumerConfig;
    return Objects.isNull(consumerConfig) ? null : consumerConfig.getConsumerId();
  }

  @Override
  public String getConsumerGroupId() {
    final ConsumerConfig consumerConfig = sharedConsumerConfig;
    return Objects.isNull(consumerConfig) ? null : consumerConfig.getConsumerGroupId();
  }

  @Override
  public String getConsumerInstanceId() {
    final ConsumerConfig consumerConfig = sharedConsumerConfig;
    return Objects.isNull(consumerConfig) ? null : consumerConfig.getConsumerInstanceId();
  }

  @Override
  public boolean hasActiveConsumer() {
    return Objects.nonNull(sharedConsumerConfig);
  }

  @Override
  public void invalidateConsumer() {
    synchronized (this) {
      consumerFenced = true;
      sliceReqHandler.clear();
      clearSharedConsumerState();
    }
  }

  @Override
  public void invalidateConnection() {
    synchronized (this) {
      connectionReplaced = true;
      sliceReqHandler.clear();
      clearSharedConsumerState();
    }
  }

  @Override
  public void releaseInFlightEvents() {
    synchronized (this) {
      final ConsumerConfig consumerConfig = sharedConsumerConfig;
      if (Objects.nonNull(consumerConfig) && !consumerInvalidated) {
        releaseInFlightEvents(consumerConfig);
      }
    }
  }

  @Override
  public void handleExit() {
    synchronized (this) {
      final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
      try {
        if (Objects.nonNull(consumerConfig)) {
          LOGGER.info(
              DataNodePipeMessages
                  .PIPE_LOG_SUBSCRIPTION_REMOVE_CONSUMER_CONFIG_WHEN_HANDLING_EXIT_3827D0E8,
              consumerConfig);
          // We should not close the consumer here because it might reuse the previous consumption
          // progress to continue consuming. When another connection has already taken ownership,
          // the receiver is invalidated and even this best-effort cleanup must be skipped.
          if (!consumerInvalidated) {
            releaseInFlightEvents(consumerConfig);
            // When handling exit, unsubscribe from topics that have already been completed as much
            // as possible to release some resources (such as the underlying pipe) in a timely
            // manner.
            unsubscribeCompleteTopics(consumerConfig);
          }
        }
      } finally {
        connectionExited = true;
        if (timeoutCleanupSuspended || hasNodeRetired()) {
          // Retiring this transport transfers timeout responsibility to the other DataNodes.
          // Discard only the local receiver state, including when removal has already rolled back.
          clearSharedConsumerState();
        }
        sliceReqHandler.clear();
        consumerConfigThreadLocal.remove();
        pollTimerThreadLocal.remove();
        authenticatedUsername = null;
      }
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeSlice(final TPipeSubscribeReq thriftReq) {
    final PipeSubscribeSliceReq sliceReq;
    try {
      sliceReq = PipeSubscribeSliceReq.fromTPipeSubscribeReq(thriftReq);
    } catch (final RuntimeException e) {
      sliceReqHandler.clear();
      return createSliceErrorResp(
          DataNodePipeMessages
              .MESSAGE_SUBSCRIPTION_MALFORMED_REQUEST_SLICE_RESEND_THE_COMPLETE_REQUEST_STARTING_FROM_SLICE_INDEX_0_D91FD262);
    }
    if (!sliceReqHandler.receiveSlice(sliceReq)) {
      if (sliceReq.getOriginBodySize() > maxReassembledRequestBodySize) {
        return createSliceErrorResp(
            String.format(
                DataNodePipeMessages
                    .MESSAGE_SUBSCRIPTION_REQUEST_BODY_SIZE_ARG_BYTES_EXCEEDS_THE_RECEIVER_LIMIT_OF_ARG_BYTES_SPLIT_THE_OPERATION_INTO_SMALLER_REQUESTS_C9513027,
                sliceReq.getOriginBodySize(),
                maxReassembledRequestBodySize));
      }
      return createSliceErrorResp(
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_INVALID_OR_OUT_OF_ORDER_REQUEST_SLICE_ORDERID_ARG_SLICEINDEX_ARG_SLICECOUNT_ARG_ORIGINBODYSIZE_ARG_BYTES_RESEND_THE_COMPLETE_REQUEST_STARTING_FROM_SLICE_INDEX_0_A08D6D8E,
              sliceReq.getOrderId(),
              sliceReq.getSliceIndex(),
              sliceReq.getSliceCount(),
              sliceReq.getOriginBodySize()));
    }
    return sliceReqHandler
        .makeReqIfComplete()
        .map(this::handle)
        .orElse(SUBSCRIPTION_SLICE_ACK_RESP);
  }

  private static TPipeSubscribeResp createSliceErrorResp(final String message) {
    return new TPipeSubscribeResp(
        RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_TYPE_ERROR, message),
        PipeSubscribeResponseVersion.VERSION_1.getVersion(),
        PipeSubscribeResponseType.ACK.getType());
  }

  private static int getMaxReassembledRequestBodySize() {
    final long maxFrameSize = IoTDBDescriptor.getInstance().getConfig().getThriftMaxFrameSize();
    final long desiredSize =
        Math.min(
            MAX_REASSEMBLED_REQUEST_BODY_SIZE, maxFrameSize * MAX_REASSEMBLED_REQUEST_FRAME_COUNT);
    final long memoryLimit = Math.max(maxFrameSize, Runtime.getRuntime().maxMemory() / 16);
    return (int)
        Math.min(Integer.MAX_VALUE, Math.max(maxFrameSize, Math.min(desiredSize, memoryLimit)));
  }

  @Override
  public void handleTimeout() {
    synchronized (this) {
      timeoutCleanupSuspended |= hasNodeRetired();
      if (timeoutCleanupSuspended) {
        // The SDK retires this node's connection while the consumer remains active elsewhere.
        // Rollback alone does not restore that connection: wait for a new request before allowing
        // this receiver to close the cluster consumer again.
        if (connectionExited) {
          clearSharedConsumerState();
        }
        return;
      }
      final ConsumerConfig consumerConfig = sharedConsumerConfig;
      if (Objects.isNull(consumerConfig) || inFlightRequestCount.get() > 0) {
        return;
      }
      final long timeoutMs = calculateConsumerInactivityTimeoutMs(consumerConfig);
      final long inactiveMs = System.currentTimeMillis() - lastActivityTimeMs;
      if (inactiveMs <= timeoutMs) {
        return;
      }

      final long stateVersion = consumerStateVersion;
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_IS_INACTIVE_FOR_MS_EXCEEDING_TIMEOUT_36E06B11,
          consumerConfig,
          inactiveMs,
          timeoutMs);
      try {
        closeConsumer(consumerConfig);
        // Clear the timeout state only after successful cleanup and only if it still represents the
        // same consumer activation. On failure, keep it so the timeout checker can retry.
        if (sharedConsumerConfig == consumerConfig && consumerStateVersion == stateVersion) {
          clearSharedConsumerState();
        }
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_SUBSCRIPTION_FAILED_TO_CLOSE_TIMED_OUT_CONSUMER_AFTER_MS_89CC11F1,
            consumerConfig,
            inactiveMs,
            e);
      }
    }
  }

  private static boolean isNodeRetiring() {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    return commonConfig.getNodeStatus() == NodeStatus.Removing || commonConfig.isStopping();
  }

  public static void handleNodeRetirement() {
    // A removal and rollback can both occur between timeout checks, requests, and exit callbacks.
    NODE_RETIREMENT_VERSION.incrementAndGet();
  }

  private boolean hasNodeRetired() {
    return observedNodeRetirementVersion != NODE_RETIREMENT_VERSION.get() || isNodeRetiring();
  }

  @Override
  public long remainingMs() {
    final PollTimer pollTimer = pollTimerThreadLocal.get();
    if (Objects.isNull(pollTimer)) {
      return SubscriptionConfig.getInstance().getSubscriptionDefaultTimeoutInMs();
    }
    // update timer before fetch remaining ms
    pollTimer.update();
    return pollTimer.remainingMs();
  }

  private TPipeSubscribeResp handlePipeSubscribeHandshake(final PipeSubscribeHandshakeReq req) {
    try {
      return handlePipeSubscribeHandshakeInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_HANDSHAKING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_HANDSHAKING_WITH_REQUEST_ARG_ARG_C1BC903B,
              req,
              e);
      return PipeSubscribeHandshakeResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_HANDSHAKE_ERROR, exceptionMessage),
          -1,
          "",
          "");
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeHandshakeInternal(
      final PipeSubscribeHandshakeReq req) throws SubscriptionException {
    // set consumer config thread local
    final ConsumerConfig existedConsumerConfig = consumerConfigThreadLocal.get();
    final ConsumerConfig consumerConfig = req.getConsumerConfig();
    final IClientSession currentSession = SessionManager.getInstance().getCurrSession();
    if (currentSession != null && currentSession.isInternalRpcSession()) {
      if (currentSession.getUsername() != null) {
        consumerConfig
            .getAttribute()
            .put(ConsumerConstant.USERNAME_KEY, currentSession.getUsername());
      }
      consumerConfig.getAttribute().remove(ConsumerConstant.PASSWORD_KEY);
      consumerConfig.getAttribute().remove(ConsumerConstant.ENCRYPTED_PASSWORD_KEY);
    }

    String consumerId = consumerConfig.getConsumerId();
    if (Objects.isNull(consumerId)) {
      consumerId = UUID.randomUUID().toString();
      consumerConfig.setConsumerId(consumerId);
    }
    String consumerGroupId = consumerConfig.getConsumerGroupId();
    if (Objects.isNull(consumerGroupId)) {
      consumerGroupId = UUID.randomUUID().toString();
      consumerConfig.setConsumerGroupId(consumerGroupId);
    }

    if (Objects.nonNull(existedConsumerConfig) && !existedConsumerConfig.equals(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_DETECT_STALE_CONSUMER_CONFIG_WHEN_HANDSHAKING_B0196DB8,
          existedConsumerConfig,
          consumerConfig);
      // Drop the previous consumer before replacing its validated config.
      dropConsumer(existedConsumerConfig);
      consumerConfigThreadLocal.remove();
    }

    // create consumer if not existed
    if (!SubscriptionAgent.consumer().isConsumerExisted(consumerGroupId, consumerId)) {
      createConsumer(consumerConfig);
    } else {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_THE_CONSUMER_HAS_ALREADY_EXISTED_WHEN_HANDSHAKING_3761AD81,
          consumerConfig);
    }

    // A previous inactivity cleanup or metadata race may have removed the local broker while the
    // coordinator still has a non-empty consumer-group metadata record. Reconcile that state before
    // exposing the consumer to subsequent requests. The operation is idempotent and serialized with
    // metadata pushes by SubscriptionConsumerAgent.
    SubscriptionAgent.consumer().ensureConsumerGroupBroker(consumerGroupId);

    activateConsumer(consumerConfig);
    consumerConfigThreadLocal.set(consumerConfig);

    final int dataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_SUBSCRIPTION_CONSUMER_HANDSHAKE_SUCCESSFULLY_DATA_NODE_ID_58DA6A5F,
        req.getConsumerConfig(),
        dataNodeId);
    return PipeSubscribeHandshakeResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS, dataNodeId, consumerId, consumerGroupId);
  }

  private TPipeSubscribeResp handleSubscriptionHeartbeat(final SubscriptionHeartbeatReq req) {
    try {
      return handleSubscriptionHeartbeatInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_HEARTBEAT, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_HEARTBEAT_WITH_REQUEST_ARG_ARG_790B328F,
              req,
              e);
      return PipeSubscribeHeartbeatResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_HEARTBEAT_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handleSubscriptionHeartbeatInternal(final SubscriptionHeartbeatReq req)
      throws IOException {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_HEARTBEAT_B9EFB1CC,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    final List<SubscriptionCommitContext> processorBufferedCommitContexts =
        req.getProcessorBufferedCommitContexts();
    final Set<String> subscribedTopicNames =
        SubscriptionAgent.consumer()
            .getTopicNamesSubscribedByConsumer(
                consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId());

    final TSStatus ownerStatus =
        SubscriptionAgent.topic()
            .checkTopicOwners(consumerConfig, subscribedTopicNames, isTableModel(consumerConfig));
    if (ownerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeHeartbeatResp.toTPipeSubscribeResp(ownerStatus);
    }

    final TSStatus readPermissionStatus =
        SubscriptionAgent.topic()
            .checkTopicReadPermissions(
                authenticatedUsername,
                consumerConfig,
                subscribedTopicNames,
                isTableModel(consumerConfig));
    if (readPermissionStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeHeartbeatResp.toTPipeSubscribeResp(readPermissionStatus);
    }

    final int refreshedCount =
        refreshInFlightEventLeases(consumerConfig, processorBufferedCommitContexts);
    if (Objects.nonNull(processorBufferedCommitContexts)
        && !processorBufferedCommitContexts.isEmpty()) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_REFRESHED_OF_PROCESSOR_BUFFERED_COMMIT_8C7A352A,
          consumerConfig,
          refreshedCount,
          processorBufferedCommitContexts.size());
    }

    LOGGER.info(DataNodeMiscMessages.SUBSCRIPTION_CONSUMER_HEARTBEAT_SUCCESS, consumerConfig);

    // fetch subscribed topics
    final Map<String, TopicConfig> topics =
        SubscriptionAgent.topic()
            .getTopicConfigs(subscribedTopicNames, isTableModel(consumerConfig));

    // fetch available endpoints
    final Map<Integer, TEndPoint> endPoints = new HashMap<>();
    try (final ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final IClientSession currentSession = SessionManager.getInstance().getCurrSession();
      final boolean internalRpcSession =
          Objects.nonNull(currentSession) && currentSession.isInternalRpcSession();
      final TShowDataNodesResp resp = configNodeClient.showDataNodes();
      // refer to org.apache.iotdb.session.NodesSupplier.updateDataNodeList

      for (final TDataNodeInfo dataNodeInfo : resp.getDataNodesInfoList()) {
        // ignore removing DN
        if (Objects.equals(NodeStatus.Removing.getStatus(), dataNodeInfo.getStatus())) {
          continue;
        }
        if (internalRpcSession) {
          final TEndPoint internalRpcEndPoint = dataNodeInfo.getInternalRpcEndPoint();
          if (Objects.isNull(internalRpcEndPoint)
              || Objects.isNull(internalRpcEndPoint.getIp())
              || internalRpcEndPoint.getIp().isEmpty()
              || internalRpcEndPoint.getPort() <= 0) {
            throw new SubscriptionException(
                String.format(
                    DataNodePipeMessages
                        .EXCEPTION_INTERNAL_SUBSCRIPTION_ENDPOINT_DISCOVERY_FAILED_BECAUSE_DATANODE_ARG_DID_NOT_REPORT_AN_INTERNAL_RPC_ENDPOINT_45E4D232,
                    dataNodeInfo.getDataNodeId()));
          }
          endPoints.put(dataNodeInfo.getDataNodeId(), internalRpcEndPoint);
        } else {
          final String ip = dataNodeInfo.getRpcAddresss();
          final int port = dataNodeInfo.getRpcPort();
          if (ip != null && port != 0) {
            endPoints.put(dataNodeInfo.getDataNodeId(), new TEndPoint(ip, port));
          }
        }
      }
    } catch (final ClientManagerException | TException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_EXCEPTION_OCCURRED_WHEN_FETCH_ENDPOINTS_FOR_CONSUMER_IN_325B571A,
          consumerConfig,
          e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_FETCH_ENDPOINTS_FOR_CONSUMER_ARG_IN_CONFIG_NODE_EXCEPTION_IS_ARG_267904CB,
              consumerConfig,
              e);
      throw new SubscriptionException(exceptionMessage);
    }

    // fetch topics should be unsubscribed
    final List<String> topicNamesToUnsubscribe =
        SubscriptionAgent.broker().fetchTopicNamesToUnsubscribe(consumerConfig, topics.keySet());
    // here we did not immediately unsubscribe from topics in order to allow the client to perceive
    // completed topics

    return PipeSubscribeHeartbeatResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS, topics, endPoints, topicNamesToUnsubscribe);
  }

  protected int refreshInFlightEventLeases(
      final ConsumerConfig consumerConfig,
      final List<SubscriptionCommitContext> processorBufferedCommitContexts) {
    return SubscriptionAgent.broker()
        .refreshInFlightEventLeases(consumerConfig, processorBufferedCommitContexts);
  }

  protected int releaseInFlightEvents(final ConsumerConfig consumerConfig) {
    return SubscriptionAgent.broker().requeueInFlightEvents(consumerConfig);
  }

  private TPipeSubscribeResp handlePipeSubscribeSubscribe(final PipeSubscribeSubscribeReq req) {
    try {
      return handlePipeSubscribeSubscribeInternal(req);
    } catch (final SubscriptionPipeTimeoutException e) {
      return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR, e.getMessage()));
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_SUBSCRIBING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_SUBSCRIBING_WITH_REQUEST_ARG_ARG_084648A4,
              req,
              e);
      return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_SUBSCRIBE_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeSubscribeInternal(
      final PipeSubscribeSubscribeReq req) throws SubscriptionException, IOException {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_PIPESUBSCRIBESUBSCRIBEREQ_DF466A30,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    // subscribe topics
    final Set<String> topicNames = req.getTopicNames();
    final TSStatus ownerStatus =
        SubscriptionAgent.topic()
            .checkTopicOwners(consumerConfig, topicNames, isTableModel(consumerConfig));
    if (ownerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(ownerStatus);
    }
    final TSStatus readPermissionStatus =
        SubscriptionAgent.topic()
            .checkTopicReadPermissions(
                authenticatedUsername, consumerConfig, topicNames, isTableModel(consumerConfig));
    if (readPermissionStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(readPermissionStatus);
    }
    subscribe(consumerConfig, topicNames);

    LOGGER.info(
        DataNodeMiscMessages.SUBSCRIPTION_CONSUMER_SUBSCRIBE_SUCCESS, consumerConfig, topicNames);
    return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS,
        SubscriptionAgent.topic()
            .getTopicConfigs(
                SubscriptionAgent.consumer()
                    .getTopicNamesSubscribedByConsumer(
                        consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId()),
                isTableModel(consumerConfig)));
  }

  private TPipeSubscribeResp handlePipeSubscribeUnsubscribe(final PipeSubscribeUnsubscribeReq req) {
    try {
      return handlePipeSubscribeUnsubscribeInternal(req);
    } catch (final SubscriptionPipeTimeoutException e) {
      return PipeSubscribeSubscribeResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR, e.getMessage()));
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_UNSUBSCRIBING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_UNSUBSCRIBING_WITH_REQUEST_ARG_ARG_1C15D8EC,
              req,
              e);
      return PipeSubscribeUnsubscribeResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_UNSUBSCRIBE_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeUnsubscribeInternal(
      final PipeSubscribeUnsubscribeReq req) throws IOException {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_PIPESUBSCRIBEUNSUBSCRIBEREQ_673CE701,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    // unsubscribe topics
    final Set<String> topicNames = req.getTopicNames();
    unsubscribe(consumerConfig, topicNames);

    LOGGER.info(
        DataNodePipeMessages.PIPE_LOG_SUBSCRIPTION_CONSUMER_UNSUBSCRIBE_SUCCESSFULLY_AA5E0AA9,
        consumerConfig,
        topicNames);
    return PipeSubscribeUnsubscribeResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS,
        SubscriptionAgent.topic()
            .getTopicConfigs(
                SubscriptionAgent.consumer()
                    .getTopicNamesSubscribedByConsumer(
                        consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId()),
                isTableModel(consumerConfig)));
  }

  private TPipeSubscribeResp handlePipeSubscribePoll(final PipeSubscribePollReq req) {
    try {
      return handlePipeSubscribePollInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_POLLING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_POLLING_WITH_REQUEST_ARG_ARG_DE2CF98B,
              req,
              e);
      return PipeSubscribePollResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_POLL_ERROR, exceptionMessage),
          Collections.emptyList());
    } finally {
      pollTimerThreadLocal.remove();
    }
  }

  private TPipeSubscribeResp handlePipeSubscribePollInternal(final PipeSubscribePollReq req)
      throws SubscriptionException {
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_PIPESUBSCRIBEPOLLREQ_6BB9292B,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    final List<SubscriptionEvent> events;
    final SubscriptionPollRequest request = req.getRequest();

    pollTimerThreadLocal.set(new PollTimer(System.currentTimeMillis(), request.getTimeoutMs()));

    final long maxBytes = (long) (request.getMaxBytes() * POLL_PAYLOAD_SIZE_EXCEED_THRESHOLD);
    final short requestType = request.getRequestType();
    if (SubscriptionPollRequestType.isValidatedRequestType(requestType)) {
      switch (SubscriptionPollRequestType.valueOf(requestType)) {
        case POLL:
          final Set<String> pollTopicNames = ((PollPayload) request.getPayload()).getTopicNames();
          final Set<String> subscribedTopicNames =
              SubscriptionAgent.consumer()
                  .getTopicNamesSubscribedByConsumer(
                      consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId());
          final Set<String> topicNamesToCheck = new HashSet<>(pollTopicNames);
          topicNamesToCheck.removeIf(topicName -> !subscribedTopicNames.contains(topicName));
          final TSStatus ownerStatus =
              SubscriptionAgent.topic()
                  .checkTopicOwners(
                      consumerConfig, topicNamesToCheck, isTableModel(consumerConfig));
          if (ownerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(ownerStatus, Collections.emptyList());
          }
          final TSStatus readPermissionStatus =
              SubscriptionAgent.topic()
                  .checkTopicReadPermissions(
                      authenticatedUsername,
                      consumerConfig,
                      topicNamesToCheck,
                      isTableModel(consumerConfig));
          if (readPermissionStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(
                readPermissionStatus, Collections.emptyList());
          }
          events =
              handlePipeSubscribePollRequest(
                  consumerConfig,
                  (PollPayload) request.getPayload(),
                  maxBytes,
                  request.getProgressByTopic(),
                  request.getCommittedProgressByTopic());
          break;
        case POLL_FILE:
          final TSStatus tsFileOwnerStatus =
              SubscriptionAgent.topic()
                  .checkTopicOwner(
                      consumerConfig,
                      ((PollFilePayload) request.getPayload()).getCommitContext().getTopicName(),
                      isTableModel(consumerConfig));
          if (tsFileOwnerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(
                tsFileOwnerStatus, Collections.emptyList());
          }
          final String tsFileTopicName =
              ((PollFilePayload) request.getPayload()).getCommitContext().getTopicName();
          final TSStatus tsFileReadPermissionStatus =
              SubscriptionAgent.topic()
                  .checkTopicReadPermissions(
                      authenticatedUsername,
                      consumerConfig,
                      Collections.singleton(tsFileTopicName),
                      isTableModel(consumerConfig));
          if (tsFileReadPermissionStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(
                tsFileReadPermissionStatus, Collections.emptyList());
          }
          events =
              handlePipeSubscribePollTsFileRequest(
                  consumerConfig, (PollFilePayload) request.getPayload());
          break;
        case POLL_TABLETS:
          final TSStatus tabletsOwnerStatus =
              SubscriptionAgent.topic()
                  .checkTopicOwner(
                      consumerConfig,
                      ((PollTabletsPayload) request.getPayload()).getCommitContext().getTopicName(),
                      isTableModel(consumerConfig));
          if (tabletsOwnerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(
                tabletsOwnerStatus, Collections.emptyList());
          }
          final String tabletsTopicName =
              ((PollTabletsPayload) request.getPayload()).getCommitContext().getTopicName();
          final TSStatus tabletsReadPermissionStatus =
              SubscriptionAgent.topic()
                  .checkTopicReadPermissions(
                      authenticatedUsername,
                      consumerConfig,
                      Collections.singleton(tabletsTopicName),
                      isTableModel(consumerConfig));
          if (tabletsReadPermissionStatus.getCode()
              != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return PipeSubscribePollResp.toTPipeSubscribeResp(
                tabletsReadPermissionStatus, Collections.emptyList());
          }
          events =
              handlePipeSubscribePollTabletsRequest(
                  consumerConfig, (PollTabletsPayload) request.getPayload());
          break;
        default:
          events = null;
          break;
      }
    } else {
      events = null;
    }

    if (Objects.isNull(events)) {
      throw new SubscriptionException(
          String.format(DataNodeMiscMessages.UNEXPECTED_REQUEST_TYPE, requestType));
    }

    // generate response
    final AtomicLong totalSize = new AtomicLong();
    return PipeSubscribePollResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS,
        events.stream()
            .map(
                (event) -> {
                  final SubscriptionCommitContext commitContext = event.getCommitContext();
                  final SubscriptionPollResponse response = event.getCurrentResponse();
                  if (Objects.isNull(response)) {
                    final boolean isOutdated =
                        SubscriptionAgent.broker()
                            .isCommitContextOutdated(event.getCommitContext());
                    LOGGER.warn(
                        DataNodePipeMessages
                            .PIPE_LOG_SUBSCRIPTION_CONSUMER_POLL_NULL_RESPONSE_FOR_EVENT_OUTDATED_4CF7FAAA,
                        consumerConfig,
                        event,
                        isOutdated,
                        req.getRequest());
                    // nack
                    if (!isOutdated) {
                      SubscriptionAgent.broker()
                          .commit(consumerConfig, Collections.singletonList(commitContext), true);
                    }
                    return null;
                  }

                  try {
                    final ByteBuffer byteBuffer = event.getResponseByteBuffer(response);

                    // payload size control
                    final long size = byteBuffer.remaining();
                    if (totalSize.get() + size > maxBytes) {
                      throw new SubscriptionPayloadExceedException(
                          String.format(
                              DataNodePipeMessages
                                  .PIPE_EXCEPTION_PAYLOAD_SIZE_S_BYTE_S_WILL_EXCEED_THE_THRESHOLD_S_BYTE_S_6043B3D8,
                              totalSize.get() + size,
                              maxBytes));
                    }
                    totalSize.getAndAdd(size);

                    final String queueId =
                        SubscriptionPrefetchingQueue.generatePrefetchingQueueId(
                            commitContext.getConsumerGroupId(), commitContext.getTopicName());
                    if (ConsensusSubscriptionSetupHandler.isConsensusBasedTopic(
                        commitContext.getTopicName(), isTableModel(consumerConfig))) {
                      ConsensusSubscriptionPrefetchingQueueMetrics.getInstance()
                          .mark(queueId, commitContext.getRegionId(), size);
                    } else {
                      SubscriptionPrefetchingQueueMetrics.getInstance().mark(queueId, size);
                    }
                    event.invalidateCurrentResponseByteBuffer();
                    if (response.getResponseType()
                            == SubscriptionPollResponseType.WATERMARK.getType()
                        || response.getResponseType()
                            == SubscriptionPollResponseType.TABLETS.getType()) {
                      LOGGER.debug(
                          DataNodePipeMessages
                              .PIPE_LOG_SUBSCRIPTION_CONSUMER_POLL_SUCCESSFULLY_WITH_REQUEST_6BC8BFED,
                          consumerConfig,
                          response,
                          req.getRequest());
                    } else {
                      LOGGER.info(
                          DataNodePipeMessages
                              .PIPE_LOG_SUBSCRIPTION_CONSUMER_POLL_SUCCESSFULLY_WITH_REQUEST_6BC8BFED,
                          consumerConfig,
                          response,
                          req.getRequest());
                    }
                    // The buffer now owns the serialized bytes. Notify outside the event monitor
                    // so queue lifecycle locks always precede the event's payload lock.
                    event.markResponseDelivered(response);
                    return byteBuffer;
                  } catch (final Exception e) {
                    final boolean isOutdated =
                        SubscriptionAgent.broker()
                            .isCommitContextOutdated(event.getCommitContext());
                    if (e instanceof SubscriptionPayloadExceedException) {
                      LOGGER.error(
                          DataNodePipeMessages
                              .PIPE_LOG_SUBSCRIPTION_CONSUMER_POLL_EXCESSIVE_PAYLOAD_FOR_EVENT_OUTDATED_2BFF690B,
                          consumerConfig,
                          response,
                          event,
                          isOutdated,
                          req.getRequest(),
                          e);
                    } else {
                      LOGGER.warn(
                          DataNodePipeMessages
                              .PIPE_LOG_SUBSCRIPTION_CONSUMER_POLL_FOR_EVENT_OUTDATED_FAILED_WITH_0BEFF244,
                          consumerConfig,
                          response,
                          event,
                          isOutdated,
                          req.getRequest(),
                          e);
                    }
                    // A response-size overflow caused by events already added to this response is
                    // local batching backpressure, not a consumer rejection. Requeue it without
                    // increasing the poison-message nack counter.
                    if (!isOutdated) {
                      final boolean requeued =
                          e instanceof SubscriptionPayloadExceedException
                              && totalSize.get() > 0
                              && SubscriptionAgent.broker().requeue(consumerConfig, commitContext);
                      if (!requeued) {
                        SubscriptionAgent.broker()
                            .commit(consumerConfig, Collections.singletonList(commitContext), true);
                      }
                    }
                    return null;
                  }
                })
            .filter(Objects::nonNull)
            .collect(Collectors.toList()));
  }

  private List<SubscriptionEvent> handlePipeSubscribePollRequest(
      final ConsumerConfig consumerConfig,
      final PollPayload messagePayload,
      final long maxBytes,
      final Map<String, TopicProgress> progressByTopic,
      final Map<String, TopicProgress> committedProgressByTopic) {
    final Set<String> subscribedTopicNames =
        SubscriptionAgent.consumer()
            .getTopicNamesSubscribedByConsumer(
                consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId());
    final Set<String> topicNames = messagePayload.getTopicNames();
    if (topicNames.isEmpty()) {
      return Collections.emptyList();
    }

    // filter unsubscribed topics
    topicNames.removeIf((topicName) -> !subscribedTopicNames.contains(topicName));
    return SubscriptionAgent.broker()
        .poll(consumerConfig, topicNames, maxBytes, progressByTopic, committedProgressByTopic);
  }

  private List<SubscriptionEvent> handlePipeSubscribePollTsFileRequest(
      final ConsumerConfig consumerConfig, final PollFilePayload messagePayload) {
    return SubscriptionAgent.broker()
        .pollTsFile(
            consumerConfig, messagePayload.getCommitContext(), messagePayload.getWritingOffset());
  }

  private List<SubscriptionEvent> handlePipeSubscribePollTabletsRequest(
      final ConsumerConfig consumerConfig, final PollTabletsPayload messagePayload) {
    return SubscriptionAgent.broker()
        .pollTablets(consumerConfig, messagePayload.getCommitContext(), messagePayload.getOffset());
  }

  private TPipeSubscribeResp handlePipeSubscribeCommit(final PipeSubscribeCommitReq req) {
    try {
      return handlePipeSubscribeCommitInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_COMMITTING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_COMMITTING_WITH_REQUEST_ARG_ARG_9AA9866F,
              req,
              e);
      return PipeSubscribeCommitResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_COMMIT_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeCommitInternal(final PipeSubscribeCommitReq req)
      throws IOException {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_PIPESUBSCRIBECOMMITREQ_76B28EBB,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    // commit (ack or nack)
    final List<SubscriptionCommitContext> commitContexts = req.getCommitContexts();
    final TSStatus ownerStatus =
        SubscriptionAgent.topic()
            .checkTopicOwners(
                consumerConfig,
                commitContexts.stream()
                    .map(SubscriptionCommitContext::getTopicName)
                    .collect(Collectors.toSet()),
                isTableModel(consumerConfig));
    if (ownerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeCommitResp.toTPipeSubscribeResp(ownerStatus);
    }
    final boolean nack = req.isNack();
    final Set<String> subscribedTopicNames =
        SubscriptionAgent.consumer()
            .getTopicNamesSubscribedByConsumer(
                consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId());
    final List<SubscriptionCommitContext> activeCommitContexts = new ArrayList<>();
    final List<SubscriptionCommitContext> staleUnsubscribedCommitContexts = new ArrayList<>();
    for (final SubscriptionCommitContext commitContext : commitContexts) {
      if (Objects.nonNull(commitContext)
          && Objects.nonNull(commitContext.getTopicName())
          && !subscribedTopicNames.contains(commitContext.getTopicName())) {
        staleUnsubscribedCommitContexts.add(commitContext);
      } else {
        activeCommitContexts.add(commitContext);
      }
    }

    final List<SubscriptionCommitContext> brokerAcceptedCommitContexts =
        activeCommitContexts.isEmpty()
            ? Collections.emptyList()
            : SubscriptionAgent.broker().commit(consumerConfig, activeCommitContexts, nack);
    final List<SubscriptionCommitContext> acceptedCommitContexts =
        new ArrayList<>(
            brokerAcceptedCommitContexts.size() + staleUnsubscribedCommitContexts.size());
    acceptedCommitContexts.addAll(brokerAcceptedCommitContexts);
    acceptedCommitContexts.addAll(staleUnsubscribedCommitContexts);

    if (Objects.equals(acceptedCommitContexts.size(), commitContexts.size())) {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_ACCEPTED_SUCCESSFULLY_58D1C111,
          consumerConfig,
          nack,
          summarizeCommitContexts(commitContexts));
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_FULL_COMMIT_CONTEXTS_CFC18359,
            consumerConfig,
            nack,
            commitContexts);
      }
    } else if (acceptedCommitContexts.isEmpty()) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_PARTIALLY_ACCEPTED_REQUESTED_87D0C038,
          consumerConfig,
          nack,
          summarizeCommitContexts(commitContexts),
          summarizeCommitContexts(acceptedCommitContexts),
          summarizeCommitContexts(staleUnsubscribedCommitContexts));
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_FULL_REQUESTED_COMMIT_1E67E8A3,
            consumerConfig,
            nack,
            commitContexts,
            acceptedCommitContexts,
            staleUnsubscribedCommitContexts);
      }
    } else {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_PARTIALLY_ACCEPTED_REQUESTED_87D0C038,
          consumerConfig,
          nack,
          summarizeCommitContexts(commitContexts),
          summarizeCommitContexts(acceptedCommitContexts),
          summarizeCommitContexts(staleUnsubscribedCommitContexts));
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_SUBSCRIPTION_CONSUMER_COMMIT_NACK_FULL_REQUESTED_COMMIT_1E67E8A3,
            consumerConfig,
            nack,
            commitContexts,
            acceptedCommitContexts,
            staleUnsubscribedCommitContexts);
      }
    }

    return PipeSubscribeCommitResp.toTPipeSubscribeResp(
        RpcUtils.SUCCESS_STATUS,
        acceptedCommitContexts,
        SubscriptionAgent.broker()
            .getConsensusCommittedProgressByTopic(
                consumerConfig, brokerAcceptedCommitContexts, nack));
  }

  private static String summarizeCommitContexts(
      final List<SubscriptionCommitContext> commitContexts) {
    if (Objects.isNull(commitContexts) || commitContexts.isEmpty()) {
      return "count=0";
    }

    long minLocalSeq = Long.MAX_VALUE;
    long maxLocalSeq = Long.MIN_VALUE;
    long minPhysicalTime = Long.MAX_VALUE;
    long maxPhysicalTime = Long.MIN_VALUE;
    final Set<String> regionIds = new LinkedHashSet<>();
    final Set<String> topicNames = new LinkedHashSet<>();

    for (final SubscriptionCommitContext commitContext : commitContexts) {
      if (Objects.isNull(commitContext)) {
        continue;
      }
      topicNames.add(commitContext.getTopicName());
      regionIds.add(commitContext.getRegionId());

      final long localSeq = commitContext.getLocalSeq();
      minLocalSeq = Math.min(minLocalSeq, localSeq);
      maxLocalSeq = Math.max(maxLocalSeq, localSeq);

      final long physicalTime = commitContext.getPhysicalTime();
      minPhysicalTime = Math.min(minPhysicalTime, physicalTime);
      maxPhysicalTime = Math.max(maxPhysicalTime, physicalTime);
    }

    return String.format(
        "count=%d, topics=%s, regions=%s, localSeqRange=%s, physicalTimeRange=%s",
        commitContexts.size(),
        summarizeStringSet(topicNames, 2),
        summarizeStringSet(regionIds, 4),
        minLocalSeq == Long.MAX_VALUE ? "N/A" : "[" + minLocalSeq + ", " + maxLocalSeq + "]",
        minPhysicalTime == Long.MAX_VALUE
            ? "N/A"
            : "[" + minPhysicalTime + ", " + maxPhysicalTime + "]");
  }

  private static String summarizeStringSet(final Set<String> values, final int maxDisplayCount) {
    if (Objects.isNull(values) || values.isEmpty()) {
      return "[]";
    }

    final List<String> displayValues =
        values.stream().limit(maxDisplayCount).collect(Collectors.toList());
    if (values.size() <= maxDisplayCount) {
      return displayValues.toString();
    }
    return displayValues + "...(" + values.size() + " total)";
  }

  private TPipeSubscribeResp handlePipeSubscribeClose(final PipeSubscribeCloseReq req) {
    try {
      return handlePipeSubscribeCloseInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_CLOSING, req, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_CLOSING_WITH_REQUEST_ARG_ARG_1E3215D2,
              req,
              e);
      return PipeSubscribeCloseResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_CLOSE_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handlePipeSubscribeCloseInternal(final PipeSubscribeCloseReq req) {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_PIPESUBSCRIBECLOSEREQ_717660F8,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    closeConsumer(consumerConfig);
    consumerConfigThreadLocal.remove();
    pollTimerThreadLocal.remove();
    clearSharedConsumerState();
    return PipeSubscribeCloseResp.toTPipeSubscribeResp(RpcUtils.SUCCESS_STATUS);
  }

  private TPipeSubscribeResp handleSubscriptionSeek(final SubscriptionSeekReq req) {
    try {
      return handleSubscriptionSeekInternal(req);
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_LOG_EXCEPTION_OCCURRED_WHEN_SEEKING_WITH_REQUEST_6B581543,
          req,
          e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_SEEKING_WITH_REQUEST_ARG_ARG_97D0AD1C,
              req,
              e);
      return PipeSubscribeSeekResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_SEEK_ERROR, exceptionMessage));
    }
  }

  private TPipeSubscribeResp handleSubscriptionSeekInternal(final SubscriptionSeekReq req) {
    // check consumer config thread local
    final ConsumerConfig consumerConfig = consumerConfigThreadLocal.get();
    if (Objects.isNull(consumerConfig)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_MISSING_CONSUMER_CONFIG_WHEN_HANDLING_SUBSCRIPTION_B85D47A4,
          req);
      return SUBSCRIPTION_MISSING_CONSUMER_RESP;
    }

    final String topicName = req.getTopicName();
    final short seekType = req.getSeekType();

    // Owner fencing: seek mutates the consumption progress, so a stale owner must not be allowed to
    // move the position after an ownership transfer (otherwise it could corrupt the new owner's
    // recovery point). This must be guarded just like commit.
    final TSStatus ownerStatus =
        SubscriptionAgent.topic()
            .checkTopicOwner(consumerConfig, topicName, isTableModel(consumerConfig));
    if (ownerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return PipeSubscribeSeekResp.toTPipeSubscribeResp(ownerStatus);
    }

    if (seekType == SubscriptionSeekReq.SEEK_TO_TOPIC_PROGRESS) {
      SubscriptionAgent.broker()
          .seekToTopicProgress(consumerConfig, topicName, req.getTopicProgress());
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_SEEK_TOPIC_TO_TOPICPROGRESS_REGIONCOUNT_41702313,
          consumerConfig,
          topicName,
          req.getTopicProgress().getRegionProgress().size());
    } else if (seekType == SubscriptionSeekReq.SEEK_AFTER_TOPIC_PROGRESS) {
      SubscriptionAgent.broker()
          .seekAfterTopicProgress(consumerConfig, topicName, req.getTopicProgress());
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_CONSUMER_SEEKAFTER_TOPIC_TO_TOPICPROGRESS_REGIONCOUNT_838584F8,
          consumerConfig,
          topicName,
          req.getTopicProgress().getRegionProgress().size());
    } else if (seekType == SubscriptionSeekReq.SEEK_TO_BEGINNING
        || seekType == SubscriptionSeekReq.SEEK_TO_END) {
      SubscriptionAgent.broker().seek(consumerConfig, topicName, seekType);
      LOGGER.info(
          DataNodePipeMessages.PIPE_LOG_SUBSCRIPTION_CONSUMER_SEEK_TOPIC_WITH_SEEKTYPE_799FF449,
          consumerConfig,
          topicName,
          seekType);
    } else {
      final String errorMessage =
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_UNSUPPORTED_SEEKTYPE_ARG_FOR_TOPIC_ARG_CONSENSUS_SUBSCRIPTION_ONLY_SUPPORTS_SEEKTOBEGINNING_SEEKTOEND_SEEK_TOPICPROGRESS_AND_SEEKAFTER_TOPICPROGRESS_5A3436C3,
              seekType,
              topicName);
      LOGGER.warn(errorMessage);
      return PipeSubscribeSeekResp.toTPipeSubscribeResp(
          RpcUtils.getStatus(TSStatusCode.SUBSCRIPTION_SEEK_ERROR, errorMessage));
    }

    return PipeSubscribeSeekResp.toTPipeSubscribeResp(RpcUtils.SUCCESS_STATUS);
  }

  void closeConsumer(final ConsumerConfig consumerConfig) {
    // unsubscribe all subscribed topics
    final Set<String> topicNames =
        SubscriptionAgent.consumer()
            .getTopicNamesSubscribedByConsumer(
                consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId());
    if (!topicNames.isEmpty()) {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_UNSUBSCRIBE_ALL_SUBSCRIBED_TOPICS_BEFORE_CLOSE_BFB787AE,
          topicNames,
          consumerConfig);
      try {
        unsubscribe(consumerConfig, topicNames);
      } catch (final SubscriptionPipeTimeoutException e) {
        LOGGER.warn(e.getMessage());
        // continue drop consumer operation
      } // rethrow other exceptions
    }

    // drop consumer if existed
    if (SubscriptionAgent.consumer()
        .isConsumerExisted(consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId())) {
      dropConsumer(consumerConfig);
    } else {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SUBSCRIPTION_THE_CONSUMER_DOES_NOT_EXISTED_WHEN_CLOSING_CCB63DCB,
          consumerConfig);
    }

    LOGGER.info(DataNodeMiscMessages.SUBSCRIPTION_CONSUMER_CLOSE_SUCCESS, consumerConfig);
  }

  private void unsubscribeCompleteTopics(final ConsumerConfig consumerConfig) {
    // fetch subscribed topics
    final Map<String, TopicConfig> topics = fetchSubscribedTopicConfigs(consumerConfig);

    // fetch topics should be unsubscribed
    final List<String> topicNamesToUnsubscribe =
        fetchTopicNamesToUnsubscribe(consumerConfig, topics.keySet());

    // If it is empty, it could be that the consumer has been closed, or there are no completed
    // topics. In this case, it should immediately return.
    if (topicNamesToUnsubscribe.isEmpty()) {
      return;
    }

    // Retained snapshot topics coordinate completion across all DataNodes on the client side; a
    // single DataNode disconnecting must not globally unsubscribe the consumer while other
    // DataNodes may still be streaming historical data.
    final Set<String> unsubscribableTopicNames = new HashSet<>();
    for (final String topicName : topicNamesToUnsubscribe) {
      final TopicConfig topicConfig = topics.get(topicName);
      if (Objects.nonNull(topicConfig)
          && topicConfig.isSnapshotMode()
          && topicConfig.isProgressRetainedAfterUnsubscribe()) {
        continue;
      }
      unsubscribableTopicNames.add(topicName);
    }
    if (unsubscribableTopicNames.isEmpty()) {
      return;
    }

    unsubscribe(consumerConfig, unsubscribableTopicNames);
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_SUBSCRIPTION_CONSUMER_UNSUBSCRIBE_COMPLETED_TOPICS_SUCCESSFULLY_44BAFF55,
        consumerConfig,
        unsubscribableTopicNames);
  }

  Map<String, TopicConfig> fetchSubscribedTopicConfigs(final ConsumerConfig consumerConfig) {
    return SubscriptionAgent.topic()
        .getTopicConfigs(
            SubscriptionAgent.consumer()
                .getTopicNamesSubscribedByConsumer(
                    consumerConfig.getConsumerGroupId(), consumerConfig.getConsumerId()),
            isTableModel(consumerConfig));
  }

  List<String> fetchTopicNamesToUnsubscribe(
      final ConsumerConfig consumerConfig, final Set<String> topicNames) {
    return SubscriptionAgent.broker().fetchTopicNamesToUnsubscribe(consumerConfig, topicNames);
  }

  //////////////////////////// consumer operations ////////////////////////////

  private void createConsumer(final ConsumerConfig consumerConfig) throws SubscriptionException {
    try (final ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final Map<String, String> persistedConsumerAttributes =
          new HashMap<>(consumerConfig.getAttribute());
      persistedConsumerAttributes.remove(ConsumerConstant.CONSUMER_INSTANCE_ID_KEY);
      final TCreateConsumerReq req =
          new TCreateConsumerReq()
              .setConsumerId(consumerConfig.getConsumerId())
              .setConsumerGroupId(consumerConfig.getConsumerGroupId())
              .setConsumerAttributes(persistedConsumerAttributes);
      final TSStatus tsStatus = configNodeClient.createConsumer(req);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_UNEXPECTED_STATUS_CODE_WHEN_CREATING_CONSUMER_IN_CONFIG_5D2E1B97,
            tsStatus,
            consumerConfig);
        final String exceptionMessage =
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_SUBSCRIPTION_FAILED_TO_CREATE_CONSUMER_ARG_IN_CONFIG_NODE_STATUS_IS_ARG_051923FB,
                consumerConfig,
                tsStatus);
        throw new SubscriptionException(exceptionMessage);
      }
    } catch (final ClientManagerException | TException e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_CREATING_CONSUMER, consumerConfig, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_CREATE_CONSUMER_ARG_IN_CONFIG_NODE_EXCEPTION_IS_ARG_6152986E,
              consumerConfig,
              e);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private void dropConsumer(final ConsumerConfig consumerConfig) throws SubscriptionException {
    try (final ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TCloseConsumerReq req =
          new TCloseConsumerReq()
              .setConsumerId(consumerConfig.getConsumerId())
              .setConsumerGroupId(consumerConfig.getConsumerGroupId());
      final TSStatus tsStatus = configNodeClient.closeConsumer(req);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_UNEXPECTED_STATUS_CODE_WHEN_CLOSING_CONSUMER_IN_CONFIG_NODE_0C2E0CE6,
            tsStatus,
            consumerConfig);
        final String exceptionMessage =
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_SUBSCRIPTION_FAILED_TO_CLOSE_CONSUMER_ARG_IN_CONFIG_NODE_STATUS_IS_ARG_F31E2A0F,
                consumerConfig,
                tsStatus);
        throw new SubscriptionException(exceptionMessage);
      }
    } catch (final ClientManagerException | TException e) {
      LOGGER.warn(DataNodeMiscMessages.SUBSCRIPTION_EXCEPTION_CLOSING_CONSUMER, consumerConfig, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_CLOSE_CONSUMER_ARG_IN_CONFIG_NODE_EXCEPTION_IS_ARG_11845DE5,
              consumerConfig,
              e);
      throw new SubscriptionException(exceptionMessage);
    }

    // TODO: broker TTL if no consumer in consumer group
  }

  void subscribe(final ConsumerConfig consumerConfig, final Set<String> topicNames)
      throws SubscriptionException {
    try (final ConfigNodeClient configNodeClient =
        subscriptionClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TSubscribeReq req =
          new TSubscribeReq()
              .setConsumerId(consumerConfig.getConsumerId())
              .setConsumerGroupId(consumerConfig.getConsumerGroupId())
              .setTopicNames(topicNames)
              .setIsTableModel(isTableModel(consumerConfig));
      final TSStatus tsStatus = configNodeClient.createSubscription(req);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_UNEXPECTED_STATUS_CODE_WHEN_SUBSCRIBING_TOPICS_FOR_CONSUMER_8676DA8A,
            tsStatus,
            topicNames,
            consumerConfig);
        final String exceptionMessage =
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_SUBSCRIPTION_FAILED_TO_SUBSCRIBE_TOPICS_ARG_FOR_CONSUMER_ARG_IN_CONFIG_NODE_STATUS_IS_ARG_9F933EBA,
                topicNames,
                consumerConfig,
                tsStatus);
        if (TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR.getStatusCode() == tsStatus.getCode()) {
          throw new SubscriptionPipeTimeoutException(exceptionMessage);
        } else {
          throw new SubscriptionException(exceptionMessage);
        }
      }
    } catch (final ClientManagerException | TException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_EXCEPTION_OCCURRED_WHEN_SUBSCRIBING_TOPICS_FOR_CONSUMER_E5D72F10,
          topicNames,
          consumerConfig,
          e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_SUBSCRIBE_TOPICS_ARG_FOR_CONSUMER_ARG_IN_CONFIG_NODE_EXCEPTION_IS_ARG_0B6D1355,
              topicNames,
              consumerConfig,
              e);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  void unsubscribe(final ConsumerConfig consumerConfig, final Set<String> topicNames)
      throws SubscriptionException {
    try (final ConfigNodeClient configNodeClient =
        subscriptionClientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TUnsubscribeReq req =
          new TUnsubscribeReq()
              .setConsumerId(consumerConfig.getConsumerId())
              .setConsumerGroupId(consumerConfig.getConsumerGroupId())
              .setTopicNames(topicNames)
              .setIsTableModel(isTableModel(consumerConfig));
      final TSStatus tsStatus = configNodeClient.dropSubscription(req);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != tsStatus.getCode()) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_UNEXPECTED_STATUS_CODE_WHEN_UNSUBSCRIBING_TOPICS_FOR_CONSUMER_EFC771F0,
            tsStatus,
            topicNames,
            consumerConfig);
        final String exceptionMessage =
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_SUBSCRIPTION_FAILED_TO_UNSUBSCRIBE_TOPICS_ARG_FOR_CONSUMER_ARG_IN_CONFIG_NODE_STATUS_IS_ARG_74DF0145,
                topicNames,
                consumerConfig,
                tsStatus);
        if (TSStatusCode.SUBSCRIPTION_PIPE_TIMEOUT_ERROR.getStatusCode() == tsStatus.getCode()) {
          throw new SubscriptionPipeTimeoutException(exceptionMessage);
        } else {
          throw new SubscriptionException(exceptionMessage);
        }
      }
    } catch (final ClientManagerException | TException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_EXCEPTION_OCCURRED_WHEN_UNSUBSCRIBING_TOPICS_FOR_CONSUMER_FE4B3CEE,
          topicNames,
          consumerConfig,
          e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_UNSUBSCRIBE_TOPICS_ARG_FOR_CONSUMER_ARG_IN_CONFIG_NODE_EXCEPTION_IS_ARG_A92043B5,
              topicNames,
              consumerConfig,
              e);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private boolean beforeHandle(final short reqType) {
    synchronized (this) {
      // A request on a restored node starts a fresh local inactivity deadline.
      observedNodeRetirementVersion = NODE_RETIREMENT_VERSION.get();
      timeoutCleanupSuspended = isNodeRetiring();
      connectionExited = false;
      final boolean isHandshake = PipeSubscribeRequestType.HANDSHAKE.getType() == reqType;
      // Replaced connections are terminal, even when the consumer instance itself is still valid.
      // An old connection must not handshake again and replace the current connection in turn.
      final boolean isObsoleteRequest = consumerFenced || connectionReplaced;
      if (consumerInvalidated) {
        consumerConfigThreadLocal.remove();
        pollTimerThreadLocal.remove();
        if (isHandshake && !isObsoleteRequest) {
          consumerInvalidated = false;
        }
      }
      inFlightRequestCount.incrementAndGet();
      lastActivityTimeMs = System.currentTimeMillis();
      return isObsoleteRequest;
    }
  }

  private void activateConsumer(final ConsumerConfig consumerConfig) {
    synchronized (this) {
      sharedConsumerConfig = consumerConfig;
      consumerInvalidated = false;
      lastActivityTimeMs = System.currentTimeMillis();
      consumerStateVersion++;
    }
  }

  private synchronized void clearSharedConsumerState() {
    if (Objects.nonNull(sharedConsumerConfig) || !consumerInvalidated) {
      sharedConsumerConfig = null;
      consumerInvalidated = true;
      consumerStateVersion++;
    }
  }

  private long calculateConsumerInactivityTimeoutMs(final ConsumerConfig consumerConfig) {
    return Math.max(
        SubscriptionConfig.getInstance().getSubscriptionDefaultTimeoutInMs(),
        consumerConfig.getHeartbeatIntervalMs() * HEARTBEAT_TIMEOUT_MULTIPLIER);
  }

  private static boolean isTableModel(final ConsumerConfig consumerConfig) {
    final String consumerGroupId = consumerConfig.getConsumerGroupId();
    if (Objects.isNull(consumerGroupId)) {
      return false;
    }
    if (SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId)) {
      return SubscriptionAgent.consumer().isTableModel(consumerGroupId);
    }
    // A successful handshake reaches this point only after ConfigNode has accepted createConsumer.
    // ConfigNode validates dialect consistency for an existing group, so the handshake dialect is
    // the accepted model while its metadata push is still in flight.
    return SystemConstant.SQL_DIALECT_TABLE_VALUE.equalsIgnoreCase(consumerConfig.getSqlDialect());
  }
}
