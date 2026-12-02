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

package org.apache.iotdb.db.pipe.processor.twostage.exchange.sender;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowDataNodesResp;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.processor.twostage.combiner.PipeCombineHandlerManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class TwoStageAggregateSender implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(TwoStageAggregateSender.class);

  private static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();

  private static final String USE_ENCRYPTED_PASSWORD_KEY = "use_encrypted_password";

  private final String pipeName;
  private final long creationTime;
  private final UserEntity sourceUserEntity;
  private final String sourcePassword;

  private static final AtomicLong DATANODE_ID_2_END_POINTS_LAST_UPDATE_TIME = new AtomicLong(0);
  private static final AtomicReference<Map<Integer, TEndPoint>> DATANODE_ID_2_END_POINTS =
      new AtomicReference<>();

  private enum State {
    IDLE,
    REQUEST_IN_PROGRESS,
    CLOSED
  }

  private final AtomicReference<State> state = new AtomicReference<>(State.IDLE);
  private TEndPoint[] endPoints;
  private final Map<TEndPoint, IoTDBSyncClient> endPointIoTDBSyncClientMap = new HashMap<>();

  public TwoStageAggregateSender(String pipeName, long creationTime) {
    this(pipeName, creationTime, null, null);
  }

  public TwoStageAggregateSender(
      String pipeName, long creationTime, UserEntity sourceUserEntity, String sourcePassword) {
    this.pipeName = pipeName;
    this.creationTime = creationTime;
    this.sourceUserEntity = sourceUserEntity;
    this.sourcePassword = sourcePassword;
  }

  public synchronized TPipeTransferResp request(long watermark, TPipeTransferReq req)
      throws TException {
    if (!state.compareAndSet(State.IDLE, State.REQUEST_IN_PROGRESS)) {
      throw closedException();
    }
    try {
      return sendRequest(watermark, req);
    } finally {
      if (!state.compareAndSet(State.REQUEST_IN_PROGRESS, State.IDLE)) {
        closeClients();
      }
    }
  }

  private TPipeTransferResp sendRequest(long watermark, TPipeTransferReq req) throws TException {
    final boolean endPointsChanged = tryFetchEndPointsIfNecessary();
    checkOpen();
    tryConstructClients(endPointsChanged);

    final TEndPoint endPoint = endPoints[(int) Math.floorMod(watermark, endPoints.length)];
    IoTDBSyncClient client = endPointIoTDBSyncClientMap.get(endPoint);
    if (client == null) {
      client = reconstructIoTDBSyncClient(endPoint);
    }

    checkOpen();
    LOGGER.info(DataNodePipeMessages.SENDING_REQUEST_WATERMARK_TO, req, watermark, endPoint);

    try {
      return client.pipeTransfer(req);
    } catch (Exception e) {
      if (state.get() == State.CLOSED) {
        throw e;
      }
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_SEND_REQUEST_WATERMARK_TO, req, watermark, endPoint, e);
      try {
        reconstructIoTDBSyncClient(endPoint);
      } catch (Exception ex) {
        LOGGER.warn(
            DataNodePipeMessages.FAILED_TO_RECONSTRUCT_IOTDBSYNCCLIENT_AFTER_FAILURE_TO,
            endPoint,
            req,
            watermark,
            ex);
      }
      throw e;
    }
  }

  private void checkOpen() throws TTransportException {
    if (state.get() == State.CLOSED) {
      throw closedException();
    }
  }

  private TTransportException closedException() {
    return new TTransportException(
        TTransportException.NOT_OPEN,
        String.format(
            DataNodePipeMessages
                .EXCEPTION_TWO_STAGE_AGGREGATE_SENDER_FOR_PIPE_ARG_CREATION_TIME_ARG_IS_CLOSED_D76F95EA,
            pipeName,
            creationTime));
  }

  private static boolean tryFetchEndPointsIfNecessary() {
    final long currentTime = System.currentTimeMillis();

    if (DATANODE_ID_2_END_POINTS.get() != null
        && currentTime - DATANODE_ID_2_END_POINTS_LAST_UPDATE_TIME.get()
            < PIPE_CONFIG.getTwoStageAggregateSenderEndPointsCacheInMs()) {
      return false;
    }

    synchronized (DATANODE_ID_2_END_POINTS) {
      if (DATANODE_ID_2_END_POINTS.get() != null
          && currentTime - DATANODE_ID_2_END_POINTS_LAST_UPDATE_TIME.get()
              < PIPE_CONFIG.getTwoStageAggregateSenderEndPointsCacheInMs()) {
        return false;
      }

      final Map<Integer, TEndPoint> dataNodeId2EndPointMap = new HashMap<>();
      try (final ConfigNodeClient configNodeClient =
          ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        final TShowDataNodesResp showDataNodesResp = configNodeClient.showDataNodes();
        if (showDataNodesResp == null || showDataNodesResp.getDataNodesInfoList() == null) {
          throw new PipeException(DataNodePipeMessages.FAILED_TO_FETCH_DATA_NODES);
        }
        for (final TDataNodeInfo dataNodeInfo : showDataNodesResp.getDataNodesInfoList()) {
          dataNodeId2EndPointMap.put(
              dataNodeInfo.getDataNodeId(),
              new TEndPoint(dataNodeInfo.getRpcAddresss(), dataNodeInfo.getRpcPort()));
        }
      } catch (ClientManagerException | TException e) {
        throw new PipeException(DataNodePipeMessages.FAILED_TO_FETCH_DATA_NODES, e);
      }

      if (dataNodeId2EndPointMap.isEmpty()) {
        throw new PipeException(DataNodePipeMessages.NO_DATA_NODES_ENDPOINTS_FETCHED);
      }

      DATANODE_ID_2_END_POINTS.set(dataNodeId2EndPointMap);
      DATANODE_ID_2_END_POINTS_LAST_UPDATE_TIME.set(currentTime);
    }

    LOGGER.info(
        DataNodePipeMessages.DATA_NODES_ENDPOINTS_FOR_TWO_STAGE_AGGREGATION,
        DATANODE_ID_2_END_POINTS);
    return true;
  }

  private void tryConstructClients(boolean endPointsChanged) throws TTransportException {
    if (Objects.nonNull(endPoints) && !endPointsChanged) {
      return;
    }

    final Set<Integer> expectedDataNodeIdSet =
        PipeCombineHandlerManager.getInstance().getExpectedDataNodeIdSet(pipeName, creationTime);
    if (expectedDataNodeIdSet.isEmpty()) {
      throw new PipeException(DataNodePipeMessages.NO_EXPECTED_REGION_ID_SET_FETCHED);
    }

    endPoints =
        DATANODE_ID_2_END_POINTS.get().entrySet().stream()
            .filter(entry -> expectedDataNodeIdSet.contains(entry.getKey()))
            .map(Map.Entry::getValue)
            .toArray(TEndPoint[]::new);
    LOGGER.info(
        DataNodePipeMessages.END_POINTS_FOR_TWO_STAGE_AGGREGATION_PIPE,
        pipeName,
        creationTime,
        endPoints);

    for (final TEndPoint endPoint : endPoints) {
      checkOpen();
      if (endPointIoTDBSyncClientMap.containsKey(endPoint)) {
        continue;
      }

      try {
        endPointIoTDBSyncClientMap.put(endPoint, constructIoTDBSyncClient(endPoint));
      } catch (TException e) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_CONSTRUCT_IOTDBSYNCCLIENT, e);
      }
    }

    for (final TEndPoint endPoint : new HashSet<>(endPointIoTDBSyncClientMap.keySet())) {
      if (!DATANODE_ID_2_END_POINTS.get().containsValue(endPoint)) {
        try {
          endPointIoTDBSyncClientMap.remove(endPoint).close();
        } catch (Exception e) {
          LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_IOTDBSYNCCLIENT, e);
        }
      }
    }
  }

  private IoTDBSyncClient reconstructIoTDBSyncClient(TEndPoint endPoint) throws TException {
    final IoTDBSyncClient oldClient = endPointIoTDBSyncClientMap.remove(endPoint);
    if (oldClient != null) {
      try {
        oldClient.close();
      } catch (Exception e) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_OLD_IOTDBSYNCCLIENT, e);
      }
    }
    final IoTDBSyncClient newClient = constructIoTDBSyncClient(endPoint);
    endPointIoTDBSyncClientMap.put(endPoint, newClient);
    return newClient;
  }

  private IoTDBSyncClient constructIoTDBSyncClient(TEndPoint endPoint) throws TException {
    checkOpen();
    final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder()
                .setConnectionTimeoutMs(PIPE_CONFIG.getPipeSinkHandshakeTimeoutMs())
                .setRpcThriftCompressionEnabled(PIPE_CONFIG.isPipeSinkRPCThriftCompressionEnabled())
                .build(),
            endPoint.getIp(),
            endPoint.getPort(),
            false,
            null,
            null);
    try {
      checkOpen();
      openSession(client);
      return client;
    } catch (TException | RuntimeException | Error failure) {
      try {
        client.close();
      } catch (Exception | Error closeFailure) {
        if (closeFailure != failure) {
          failure.addSuppressed(closeFailure);
        }
      }
      throw failure;
    }
  }

  private void openSession(final IoTDBSyncClient client) throws TException {
    if (Objects.isNull(sourceUserEntity) || Objects.isNull(sourcePassword)) {
      throw new PipeException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_MISSING_SOURCE_CREDENTIALS_FOR_TWO_STAGE_AGGREGATE_PIPE_ARG_ARG_FF84ED01,
              pipeName,
              creationTime));
    }

    final TSOpenSessionReq openSessionReq = new TSOpenSessionReq();
    openSessionReq.setUsername(sourceUserEntity.getUsername());
    openSessionReq.setPassword(sourcePassword);
    openSessionReq.setZoneId(ZoneId.systemDefault().toString());
    openSessionReq.setClient_protocol(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
    openSessionReq.putToConfiguration("version", IoTDBConstant.ClientVersion.V_1_0.toString());
    openSessionReq.putToConfiguration(USE_ENCRYPTED_PASSWORD_KEY, Boolean.TRUE.toString());

    final TSOpenSessionResp openSessionResp = client.openSession(openSessionReq);
    if (openSessionResp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_FAILED_TO_LOGIN_FOR_TWO_STAGE_AGGREGATE_PIPE_ARG_ARG_STATUS_ARG_4CEBC1C1,
              pipeName,
              creationTime,
              openSessionResp.getStatus()));
    }
    client.setTimeout(PIPE_CONFIG.getPipeSinkTransferTimeoutMs());
  }

  @Override
  public void close() {
    if (state.getAndSet(State.CLOSED) == State.IDLE) {
      closeClients();
    }
  }

  private void closeClients() {
    for (final IoTDBSyncClient client : endPointIoTDBSyncClientMap.values()) {
      try {
        client.close();
      } catch (Exception e) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_IOTDBSYNCCLIENT, e);
      }
    }

    endPointIoTDBSyncClientMap.clear();
    endPoints = null;
  }
}
