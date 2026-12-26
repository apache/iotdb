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

package org.apache.iotdb.commons.pipe.sink.client;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV1Req;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV2Req;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferPipeReceiverRuntimeInfoCleanupReq;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_PRIORITY_STRATEGY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_RANDOM_STRATEGY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_ROUND_ROBIN_STRATEGY;

public abstract class IoTDBSyncClientManager extends IoTDBClientManager implements Closeable {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBSyncClientManager.class);

  private static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();
  private static final int RECEIVER_RUNTIME_INFO_CLEANUP_TIMEOUT_MS = 1_000;

  private final boolean useSSL;
  private final String trustStorePath;
  private final String trustStorePwd;
  private final String keyStorePath;
  private final String keyStorePwd;

  protected final Map<TEndPoint, Pair<IoTDBSyncClient, Boolean>> endPoint2ClientAndStatus =
      new ConcurrentHashMap<>();
  private final Map<TEndPoint, String> endPoint2HandshakeErrorMessage = new ConcurrentHashMap<>();

  private volatile long lastCheckClientStatusTimestamp = 0L;
  private volatile boolean transfersAborted;

  private final LoadBalancer loadBalancer;

  protected IoTDBSyncClientManager(
      List<TEndPoint> endPoints,
      boolean useSSL,
      String trustStorePath,
      String trustStorePwd,
      String keyStorePath,
      String keyStorePwd,
      /* The following parameters are used locally. */
      boolean useLeaderCache,
      String loadBalanceStrategy,
      /* The following parameters are used to handshake with the receiver. */
      UserEntity userEntity,
      String password,
      boolean shouldReceiverConvertOnTypeMismatch,
      String loadTsFileStrategy,
      boolean validateTsFile,
      boolean shouldMarkAsPipeRequest,
      final boolean skipIfNoPrivileges) {
    super(
        endPoints,
        useLeaderCache,
        userEntity,
        password,
        shouldReceiverConvertOnTypeMismatch,
        loadTsFileStrategy,
        validateTsFile,
        shouldMarkAsPipeRequest,
        skipIfNoPrivileges);

    this.useSSL = useSSL;
    this.trustStorePath = trustStorePath;
    this.trustStorePwd = trustStorePwd;
    this.keyStorePath = keyStorePath;
    this.keyStorePwd = keyStorePwd;

    for (final TEndPoint endPoint : endPoints) {
      endPoint2ClientAndStatus.put(endPoint, new Pair<>(null, false));
    }

    switch (loadBalanceStrategy) {
      case CONNECTOR_LOAD_BALANCE_ROUND_ROBIN_STRATEGY:
        loadBalancer = new RoundRobinLoadBalancer();
        break;
      case CONNECTOR_LOAD_BALANCE_RANDOM_STRATEGY:
        loadBalancer = new RandomLoadBalancer();
        break;
      case CONNECTOR_LOAD_BALANCE_PRIORITY_STRATEGY:
        loadBalancer = new PriorityLoadBalancer();
        break;
      default:
        LOGGER.warn(PipeMessages.UNKNOWN_LOAD_BALANCE_STRATEGY, loadBalanceStrategy);
        loadBalancer = new RoundRobinLoadBalancer();
    }
  }

  public void checkClientStatusAndTryReconstructIfNecessary() {
    if (System.currentTimeMillis() - lastCheckClientStatusTimestamp
        < PipeConfig.getInstance().getPipeCheckAllSyncClientLiveTimeIntervalMs()) {
      // Check whether any clients are available, if any client is available, return directly
      for (final Pair<IoTDBSyncClient, Boolean> clientAndStatus :
          endPoint2ClientAndStatus.values()) {
        if (Boolean.TRUE.equals(clientAndStatus.getRight()) && clientAndStatus.getLeft() != null) {
          return;
        }
      }
    }

    // Reconstruct all dead clients
    for (final Map.Entry<TEndPoint, Pair<IoTDBSyncClient, Boolean>> entry :
        endPoint2ClientAndStatus.entrySet()) {
      if (Boolean.TRUE.equals(entry.getValue().getRight()) && entry.getValue().getLeft() != null) {
        continue;
      }

      reconstructClient(entry.getKey());
    }

    // Check whether any clients are available
    for (final Pair<IoTDBSyncClient, Boolean> clientAndStatus : endPoint2ClientAndStatus.values()) {
      if (Boolean.TRUE.equals(clientAndStatus.getRight()) && clientAndStatus.getLeft() != null) {
        lastCheckClientStatusTimestamp = System.currentTimeMillis();
        return;
      }
    }

    // If all clients are not available, throw an exception
    final StringBuilder errorMessage =
        new StringBuilder(
            String.format(
                PipeMessages.ALL_TARGET_SERVERS_NOT_AVAILABLE, endPoint2ClientAndStatus.keySet()));
    for (final Map.Entry<TEndPoint, String> entry : endPoint2HandshakeErrorMessage.entrySet()) {
      errorMessage.append(
          String.format(
              PipeMessages.EXCEPTION_HOST_ARG_PORT_ARG_BECAUSE_ARG_E9F2BDE7,
              entry.getKey().getIp(),
              entry.getKey().getPort(),
              entry.getValue()));
    }
    throw new PipeConnectionException(errorMessage.toString());
  }

  protected void reconstructClient(TEndPoint endPoint) {
    reconstructClient(endPoint, pipeName, pipeCreationTime);
  }

  private void reconstructClient(
      final TEndPoint endPoint, final String pipeName, final long pipeCreationTime) {
    endPoint2HandshakeErrorMessage.remove(endPoint);

    final Pair<IoTDBSyncClient, Boolean> clientAndStatus = endPoint2ClientAndStatus.get(endPoint);

    if (clientAndStatus.getLeft() != null) {
      try {
        clientAndStatus.getLeft().close();
      } catch (Exception e) {
        LOGGER.warn(
            PipeMessages.FAILED_TO_CLOSE_CLIENT_WITH_TARGET,
            endPoint.getIp(),
            endPoint.getPort(),
            e.getMessage());
      }
    }

    // It is necessary to ensure that the client is initialized successfully and not null. If false
    // is returned, it means that the initialization is not successful and the handshake operation
    // is not performed.
    if (initClientAndStatus(clientAndStatus, endPoint)) {
      sendHandshakeReq(clientAndStatus, pipeName, pipeCreationTime);
    }
  }

  private boolean initClientAndStatus(
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus, final TEndPoint endPoint) {
    if (transfersAborted) {
      throw new PipeConnectionException(PipeMessages.SYNC_CLIENT_MANAGER_CLOSED);
    }

    final IoTDBSyncClient client;
    try {
      client = openClient(endPoint);
    } catch (Exception e) {
      endPoint2HandshakeErrorMessage.put(endPoint, e.getMessage());
      PipeLogger.log(
          LOGGER::warn,
          e,
          PipeMessages.FAILED_TO_INIT_CLIENT,
          endPoint.getIp(),
          endPoint.getPort(),
          e.getMessage());
      return false;
    }

    synchronized (clientAndStatus) {
      if (!transfersAborted) {
        clientAndStatus.setLeft(client);
        return true;
      }
    }
    try {
      client.close();
    } catch (final Exception e) {
      throw new PipeConnectionException(PipeMessages.SYNC_CLIENT_MANAGER_CLOSED, e);
    }
    throw new PipeConnectionException(PipeMessages.SYNC_CLIENT_MANAGER_CLOSED);
  }

  private IoTDBSyncClient openClient(final TEndPoint endPoint) throws TTransportException {
    return openClient(endPoint, PIPE_CONFIG.getPipeSinkHandshakeTimeoutMs());
  }

  protected IoTDBSyncClient openClient(final TEndPoint endPoint, final int connectionTimeoutMs)
      throws TTransportException {
    return new IoTDBSyncClient(
        new ThriftClientProperty.Builder()
            .setConnectionTimeoutMs(connectionTimeoutMs)
            .setRpcThriftCompressionEnabled(PIPE_CONFIG.isPipeSinkRPCThriftCompressionEnabled())
            .build(),
        endPoint.getIp(),
        endPoint.getPort(),
        useSSL,
        trustStorePath,
        trustStorePwd,
        keyStorePath,
        keyStorePwd);
  }

  public void sendHandshakeReq(final Pair<IoTDBSyncClient, Boolean> clientAndStatus) {
    sendHandshakeReq(clientAndStatus, pipeName, pipeCreationTime);
  }

  private void sendHandshakeReq(
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final String pipeName,
      final long pipeCreationTime) {
    final IoTDBSyncClient client = clientAndStatus.getLeft();
    try {
      // Try to handshake by PipeTransferHandshakeV2Req.
      TPipeTransferResp resp =
          client.pipeTransfer(
              buildHandshakeV2Req(buildHandshakeParams(pipeName, pipeCreationTime)));
      // Receiver may be an old version, so we need to retry to handshake by
      // PipeTransferHandshakeV1Req.
      if (resp.getStatus().getCode() == TSStatusCode.PIPE_TYPE_ERROR.getStatusCode()) {
        LOGGER.warn(
            PipeMessages.HANDSHAKE_ERROR_WITH_TARGET_RETRY,
            client.getIpAddress(),
            client.getPort(),
            resp.getStatus());
        supportModsIfIsDataNodeReceiver = false;
        resp = client.pipeTransfer(buildHandshakeV1Req());
      }

      if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.warn(
            PipeMessages.HANDSHAKE_ERROR_WITH_TARGET_SERVER,
            client.getIpAddress(),
            client.getPort(),
            resp.getStatus());
        endPoint2HandshakeErrorMessage.put(
            client.getEndPoint(),
            String.format(
                PipeMessages.MESSAGE_CODE_ARG_MESSAGE_ARG_5265299D,
                resp.getStatus().getCode(),
                resp.getStatus().getMessage()));
      } else {
        clientAndStatus.setRight(true);
        client.setTimeout(CONNECTION_TIMEOUT_MS.get());
        LOGGER.info(PipeMessages.HANDSHAKE_SUCCESS_TARGET, client.getIpAddress(), client.getPort());
      }
    } catch (Exception e) {
      LOGGER.warn(
          PipeMessages.HANDSHAKE_ERROR_WITH_TARGET_SERVER,
          client.getIpAddress(),
          client.getPort(),
          e.getMessage(),
          e);
      endPoint2HandshakeErrorMessage.put(client.getEndPoint(), e.getMessage());
    }
  }

  private Map<String, String> buildHandshakeParams(
      final String pipeName, final long pipeCreationTime) {
    final Map<String, String> params = new HashMap<>();
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, getClusterId());
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_CONVERT_ON_TYPE_MISMATCH,
        Boolean.toString(shouldReceiverConvertOnTypeMismatch));
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_LOAD_TSFILE_STRATEGY, loadTsFileStrategy);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CRC_RETRY, Boolean.toString(true));
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_USER_ID,
        String.valueOf(userEntity.getUserId()));
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, userEntity.getUsername());
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLI_HOSTNAME, userEntity.getCliHostname());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, password);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_VALIDATE_TSFILE,
        Boolean.toString(validateTsFile));
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_MARK_AS_PIPE_REQUEST,
        Boolean.toString(shouldMarkAsPipeRequest));
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_SKIP_IF, Boolean.toString(skipIfNoPrivileges));
    appendPipeInfoToHandshakeParams(params, pipeName, pipeCreationTime);
    return params;
  }

  protected abstract PipeTransferHandshakeV1Req buildHandshakeV1Req() throws IOException;

  protected abstract PipeTransferHandshakeV2Req buildHandshakeV2Req(Map<String, String> params)
      throws IOException;

  protected abstract String getClusterId();

  public Pair<IoTDBSyncClient, Boolean> getClient() {
    return loadBalancer.getClient();
  }

  public void abortTransfers() {
    transfersAborted = true;
    for (final Map.Entry<TEndPoint, Pair<IoTDBSyncClient, Boolean>> entry :
        endPoint2ClientAndStatus.entrySet()) {
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus = entry.getValue();
      final IoTDBSyncClient client;
      synchronized (clientAndStatus) {
        client = clientAndStatus.getLeft();
      }
      if (client != null) {
        try {
          client.abortTransfer();
        } catch (final Exception e) {
          LOGGER.warn(
              PipeMessages.FAILED_TO_CLOSE_CLIENT_ENDPOINT,
              entry.getKey().getIp(),
              entry.getKey().getPort(),
              e.getMessage(),
              e);
        }
      }
    }
  }

  @Override
  public void close() {
    transfersAborted = true;
    for (final Map.Entry<TEndPoint, Pair<IoTDBSyncClient, Boolean>> entry :
        endPoint2ClientAndStatus.entrySet()) {
      final TEndPoint endPoint = entry.getKey();
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus = entry.getValue();

      if (clientAndStatus == null) {
        continue;
      }

      try {
        if (clientAndStatus.getLeft() != null) {
          clientAndStatus.getLeft().close();
        }
        LOGGER.info(PipeMessages.CLIENT_CLOSED, endPoint.getIp(), endPoint.getPort());
      } catch (Exception e) {
        LOGGER.warn(
            PipeMessages.FAILED_TO_CLOSE_CLIENT_ENDPOINT,
            endPoint.getIp(),
            endPoint.getPort(),
            e.getMessage(),
            e);
      } finally {
        clientAndStatus.setRight(false);
      }
    }
    endPoint2ClientAndStatus.clear();
    endPoint2HandshakeErrorMessage.clear();
  }

  public void discardReceiverRuntimeSessions() {
    try {
      sendPipeReceiverRuntimeInfoCleanupReq(pipeName, pipeCreationTime);
    } finally {
      close();
    }
  }

  public void discardReceiverRuntimeSessions(final String pipeName, final long pipeCreationTime) {
    sendPipeReceiverRuntimeInfoCleanupReq(pipeName, pipeCreationTime);
  }

  public void registerReceiverRuntimeSessions(final String pipeName, final long pipeCreationTime) {
    if (pipeName == null) {
      return;
    }

    for (final Map.Entry<TEndPoint, Pair<IoTDBSyncClient, Boolean>> entry :
        endPoint2ClientAndStatus.entrySet()) {
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus = entry.getValue();
      if (clientAndStatus == null) {
        continue;
      }

      if (clientAndStatus.getLeft() == null || !Boolean.TRUE.equals(clientAndStatus.getRight())) {
        reconstructClient(entry.getKey(), pipeName, pipeCreationTime);
      } else {
        sendHandshakeReq(clientAndStatus, pipeName, pipeCreationTime);
      }
    }
  }

  private void sendPipeReceiverRuntimeInfoCleanupReq(
      final String pipeName, final long pipeCreationTime) {
    if (pipeName == null) {
      return;
    }

    final PipeTransferPipeReceiverRuntimeInfoCleanupReq req;
    try {
      req =
          PipeTransferPipeReceiverRuntimeInfoCleanupReq.toTPipeTransferReq(
              pipeName, pipeCreationTime);
    } catch (final IOException e) {
      LOGGER.warn(
          PipeMessages
              .LOG_FAILED_TO_BUILD_PIPE_RECEIVER_RUNTIME_INFO_CLEANUP_REQUEST_FOR_PIPE_ARG_ARG_982EAA59,
          pipeName,
          pipeCreationTime,
          e);
      return;
    }

    for (final Map.Entry<TEndPoint, Pair<IoTDBSyncClient, Boolean>> entry :
        endPoint2ClientAndStatus.entrySet()) {
      if (entry.getValue().getLeft() == null || !Boolean.TRUE.equals(entry.getValue().getRight())) {
        continue;
      }

      // A data connection can still be waiting for a transfer response, or already have
      // been closed by DROP PIPE. Use a bounded separate connection for receiver bookkeeping.
      final int cleanupTimeoutMs =
          Math.max(
              1,
              Math.min(
                  PIPE_CONFIG.getPipeSinkHandshakeTimeoutMs(),
                  RECEIVER_RUNTIME_INFO_CLEANUP_TIMEOUT_MS));
      try (final IoTDBSyncClient client = openClient(entry.getKey(), cleanupTimeoutMs)) {
        client.setTimeout(cleanupTimeoutMs);
        final TPipeTransferResp resp = client.pipeTransfer(req);
        if (resp == null || resp.getStatus() == null) {
          LOGGER.warn(
              PipeMessages
                  .LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_RESPONSE_IS_NULL_BDD53753,
              pipeName,
              pipeCreationTime,
              entry.getKey().getIp(),
              entry.getKey().getPort());
        } else if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && resp.getStatus().getCode() != TSStatusCode.PIPE_TYPE_ERROR.getStatusCode()) {
          LOGGER.warn(
              PipeMessages
                  .LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_RESPONSE_STATUS_ARG_2AFF0D91,
              pipeName,
              pipeCreationTime,
              entry.getKey().getIp(),
              entry.getKey().getPort(),
              resp.getStatus());
        }
      } catch (final Exception e) {
        LOGGER.warn(
            PipeMessages
                .LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_ACF5450E,
            pipeName,
            pipeCreationTime,
            entry.getKey().getIp(),
            entry.getKey().getPort(),
            e);
      }
    }
  }

  /////////////////////// Strategies for load balance //////////////////////////

  private interface LoadBalancer {
    Pair<IoTDBSyncClient, Boolean> getClient();
  }

  private class RoundRobinLoadBalancer implements LoadBalancer {
    @Override
    public Pair<IoTDBSyncClient, Boolean> getClient() {
      final int clientSize = endPointList.size();
      // Round-robin, find the next alive client
      for (int tryCount = 0; tryCount < clientSize; ++tryCount) {
        final int clientIndex = (int) (currentClientIndex++ % clientSize);
        final Pair<IoTDBSyncClient, Boolean> clientAndStatus =
            endPoint2ClientAndStatus.get(endPointList.get(clientIndex));
        if (Boolean.TRUE.equals(clientAndStatus.getRight()) && clientAndStatus.getLeft() != null) {
          return clientAndStatus;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_CLIENTS_DEAD);
    }
  }

  private class RandomLoadBalancer implements LoadBalancer {
    @Override
    public Pair<IoTDBSyncClient, Boolean> getClient() {
      final int clientSize = endPointList.size();
      final int clientIndex = (int) (Math.random() * clientSize);
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus =
          endPoint2ClientAndStatus.get(endPointList.get(clientIndex));
      if (Boolean.TRUE.equals(clientAndStatus.getRight()) && clientAndStatus.getLeft() != null) {
        return clientAndStatus;
      }

      // Random, find the next alive client
      for (int tryCount = 0; tryCount < clientSize - 1; ++tryCount) {
        final int nextClientIndex = (clientIndex + tryCount + 1) % clientSize;
        final Pair<IoTDBSyncClient, Boolean> nextClientAndStatus =
            endPoint2ClientAndStatus.get(endPointList.get(nextClientIndex));
        if (Boolean.TRUE.equals(nextClientAndStatus.getRight())
            && nextClientAndStatus.getLeft() != null) {
          return nextClientAndStatus;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_CLIENTS_DEAD);
    }
  }

  private class PriorityLoadBalancer implements LoadBalancer {
    @Override
    public Pair<IoTDBSyncClient, Boolean> getClient() {
      // Priority, find the first alive client
      for (final TEndPoint endPoint : endPointList) {
        final Pair<IoTDBSyncClient, Boolean> clientAndStatus =
            endPoint2ClientAndStatus.get(endPoint);
        if (Boolean.TRUE.equals(clientAndStatus.getRight()) && clientAndStatus.getLeft() != null) {
          return clientAndStatus;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_CLIENTS_DEAD);
    }
  }
}
