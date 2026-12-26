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

package org.apache.iotdb.commons.pipe.sink.protocol;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClientManager;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFilePieceReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.pipe.api.annotation.TableModel;
import org.apache.iotdb.pipe.api.annotation.TreeModel;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeConnectorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.IOTDB_THRIFT_CONNECTOR;
import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.IOTDB_THRIFT_SSL_CONNECTOR;
import static org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin.IOTDB_THRIFT_SSL_SINK;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LEADER_CACHE_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LEADER_CACHE_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_KEY_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_KEY_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_LEADER_CACHE_ENABLE_KEY;

@TreeModel
@TableModel
public abstract class IoTDBSslSyncSink extends IoTDBSink {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBSslSyncSink.class);

  private volatile IoTDBSyncClientManager clientManager;

  protected IoTDBSyncClientManager getClientManager() {
    if (clientManager == null) {
      throw new IllegalStateException(PipeMessages.SYNC_CLIENT_MANAGER_CLOSED);
    }
    return clientManager;
  }

  @Override
  public void validate(final PipeParameterValidator validator) throws Exception {
    super.validate(validator);

    final PipeParameters parameters = validator.getParameters();

    final String userSpecifiedConnectorName =
        parameters
            .getStringOrDefault(
                ImmutableList.of(CONNECTOR_KEY, SINK_KEY),
                IOTDB_THRIFT_CONNECTOR.getPipePluginName())
            .toLowerCase();

    validator
        .validate(
            args -> !((boolean) args[0]) || ((boolean) args[1] && (boolean) args[2]),
            String.format(
                PipeMessages.SSL_TRUST_STORE_PAIR_REQUIRED_WHEN_SSL_ENABLED,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY,
                PipeParameters.KeyReducer.reduce(CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY),
                PipeParameters.KeyReducer.reduce(CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY)),
            IOTDB_THRIFT_SSL_CONNECTOR.getPipePluginName().equals(userSpecifiedConnectorName)
                || IOTDB_THRIFT_SSL_SINK.getPipePluginName().equals(userSpecifiedConnectorName)
                || parameters.getBooleanOrDefault(
                    Arrays.asList(CONNECTOR_IOTDB_SSL_ENABLE_KEY, SINK_IOTDB_SSL_ENABLE_KEY),
                    false),
            hasCompleteAttributePair(
                parameters,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY),
            hasNoHalfAttributePair(
                parameters,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY,
                SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY))
        .validate(
            args -> (boolean) args[0] == (boolean) args[1],
            String.format(
                PipeMessages.SSL_KEY_STORE_PATH_AND_PASSWORD_MUST_BE_SPECIFIED_TOGETHER,
                CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY,
                CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY,
                SINK_IOTDB_SSL_KEY_STORE_PATH_KEY,
                SINK_IOTDB_SSL_KEY_STORE_PWD_KEY,
                PipeParameters.KeyReducer.reduce(CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY),
                PipeParameters.KeyReducer.reduce(CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY)),
            true,
            hasNoHalfAttributePair(
                parameters,
                CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY,
                CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY,
                SINK_IOTDB_SSL_KEY_STORE_PATH_KEY,
                SINK_IOTDB_SSL_KEY_STORE_PWD_KEY));
  }

  private static boolean hasCompleteAttributePair(
      final PipeParameters parameters,
      final String connectorLeftKey,
      final String connectorRightKey,
      final String sinkLeftKey,
      final String sinkRightKey) {
    return hasExactAttributePair(parameters, connectorLeftKey, connectorRightKey)
        || hasExactAttributePair(parameters, sinkLeftKey, sinkRightKey)
        || hasExactAttributePair(
            parameters,
            PipeParameters.KeyReducer.reduce(connectorLeftKey),
            PipeParameters.KeyReducer.reduce(connectorRightKey));
  }

  private static boolean hasNoHalfAttributePair(
      final PipeParameters parameters,
      final String connectorLeftKey,
      final String connectorRightKey,
      final String sinkLeftKey,
      final String sinkRightKey) {
    return hasBothOrNoneExactAttributes(parameters, connectorLeftKey, connectorRightKey)
        && hasBothOrNoneExactAttributes(parameters, sinkLeftKey, sinkRightKey)
        && hasBothOrNoneExactAttributes(
            parameters,
            PipeParameters.KeyReducer.reduce(connectorLeftKey),
            PipeParameters.KeyReducer.reduce(connectorRightKey));
  }

  private static boolean hasExactAttributePair(
      final PipeParameters parameters, final String leftKey, final String rightKey) {
    return hasExactAttribute(parameters, leftKey) && hasExactAttribute(parameters, rightKey);
  }

  private static boolean hasBothOrNoneExactAttributes(
      final PipeParameters parameters, final String leftKey, final String rightKey) {
    return hasExactAttribute(parameters, leftKey) == hasExactAttribute(parameters, rightKey);
  }

  private static boolean hasExactAttribute(final PipeParameters parameters, final String key) {
    return parameters.getAttribute().containsKey(key);
  }

  @Override
  public void customize(
      final PipeParameters parameters, final PipeConnectorRuntimeConfiguration configuration)
      throws Exception {
    super.customize(parameters, configuration);

    // ssl transport configuration
    final String userSpecifiedConnectorName =
        parameters
            .getStringOrDefault(
                ImmutableList.of(CONNECTOR_KEY, SINK_KEY),
                IOTDB_THRIFT_CONNECTOR.getPipePluginName())
            .toLowerCase();
    final boolean useSSL =
        IOTDB_THRIFT_SSL_CONNECTOR.getPipePluginName().equals(userSpecifiedConnectorName)
            || IOTDB_THRIFT_SSL_SINK.getPipePluginName().equals(userSpecifiedConnectorName)
            || parameters.getBooleanOrDefault(
                Arrays.asList(CONNECTOR_IOTDB_SSL_ENABLE_KEY, SINK_IOTDB_SSL_ENABLE_KEY), false);
    final String trustStorePath =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY, SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY);
    final String trustStorePwd =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY, SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY);
    final String keyStorePath =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY, SINK_IOTDB_SSL_KEY_STORE_PATH_KEY);
    final String keyStorePwd =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY, SINK_IOTDB_SSL_KEY_STORE_PWD_KEY);

    // leader cache configuration
    final boolean useLeaderCache =
        parameters.getBooleanOrDefault(
            Arrays.asList(SINK_LEADER_CACHE_ENABLE_KEY, CONNECTOR_LEADER_CACHE_ENABLE_KEY),
            CONNECTOR_LEADER_CACHE_ENABLE_DEFAULT_VALUE);

    clientManager =
        constructClient(
            nodeUrls,
            useSSL,
            trustStorePath,
            trustStorePwd,
            keyStorePath,
            keyStorePwd,
            useLeaderCache,
            loadBalanceStrategy,
            userEntity,
            password,
            shouldReceiverConvertOnTypeMismatch,
            loadTsFileStrategy,
            loadTsFileValidation,
            shouldMarkAsPipeRequest,
            skipIfNoPrivileges);
    clientManager.setPipeInfo(pipeName, creationTime);
  }

  protected abstract IoTDBSyncClientManager constructClient(
      final List<TEndPoint> nodeUrls,
      final boolean useSSL,
      final String trustStorePath,
      final String trustStorePwd,
      final String keyStorePath,
      final String keyStorePwd,
      /* The following parameters are used locally. */
      final boolean useLeaderCache,
      final String loadBalanceStrategy,
      /* The following parameters are used to handshake with the receiver. */
      final UserEntity userEntity,
      final String password,
      final boolean shouldReceiverConvertOnTypeMismatch,
      final String loadTsFileStrategy,
      final boolean validateTsFile,
      final boolean shouldMarkAsPipeRequest,
      final boolean skipIfNoPrivileges);

  @Override
  public void handshake() throws Exception {
    getClientManager().checkClientStatusAndTryReconstructIfNecessary();
  }

  @Override
  public void heartbeat() {
    try {
      handshake();
    } catch (final Exception e) {
      LOGGER.warn(PipeMessages.FAILED_TO_RECONNECT, e.getMessage(), e);
    }
  }

  protected boolean transferFilePieces(
      final Map<Pair<String, Long>, Double> pipe2WeightMap,
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final boolean isMultiFile)
      throws PipeException, IOException {
    final int readFileBufferSize = PipeConfig.getInstance().getPipeSinkReadFileBufferSize();
    final byte[] readBuffer = new byte[readFileBufferSize];
    long position = 0;
    try (final RandomAccessFile reader = new RandomAccessFile(file, "r")) {
      while (true) {
        final int readLength = reader.read(readBuffer);
        if (readLength == -1) {
          break;
        }
        mayLimitRateAndRecordIO(readLength);

        final byte[] payLoad =
            readLength == readFileBufferSize
                ? readBuffer
                : Arrays.copyOfRange(readBuffer, 0, readLength);
        final PipeTransferFilePieceResp resp;
        try {
          final TPipeTransferReq req =
              compressIfNeeded(
                  isMultiFile
                      ? getTransferMultiFilePieceReq(file.getName(), position, payLoad)
                      : getTransferSingleFilePieceReq(file.getName(), position, payLoad));
          for (final Map.Entry<Pair<String, Long>, Double> entry : pipe2WeightMap.entrySet()) {
            if (!rateLimitIfNeededAndCheckPipeAlive(
                entry.getKey().getLeft(),
                entry.getKey().getRight(),
                clientAndStatus.getLeft().getEndPoint(),
                (long) (req.getBody().length * entry.getValue()))) {
              return false;
            }
          }
          resp =
              PipeTransferFilePieceResp.fromTPipeTransferResp(
                  clientAndStatus.getLeft().pipeTransfer(req));
        } catch (final Exception e) {
          clientAndStatus.setRight(false);
          throw new PipeConnectionException(
              String.format(
                  PipeMessages.EXCEPTION_NETWORK_ERROR_TRANSFER_FILE_ARG_BECAUSE_ARG_BC25323C,
                  file,
                  e.getMessage()),
              e);
        }

        position += readLength;

        final TSStatus status = resp.getStatus();
        // This case only happens when the connection is broken, and the connector is reconnected
        // to the receiver, then the receiver will redirect the file position to the last position
        if (status.getCode() == TSStatusCode.PIPE_TRANSFER_FILE_OFFSET_RESET.getStatusCode()) {
          position = resp.getEndWritingOffset();
          reader.seek(position);
          LOGGER.info(PipeMessages.REDIRECT_FILE_POSITION, position);
          continue;
        }

        // Send handshake req and then re-transfer the event
        if (status.getCode()
            == TSStatusCode.PIPE_CONFIG_RECEIVER_HANDSHAKE_NEEDED.getStatusCode()) {
          getClientManager().sendHandshakeReq(clientAndStatus);
        }
        // Only handle the failed statuses to avoid string format performance overhead
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
          receiverStatusHandler.handle(
              resp.getStatus(),
              String.format(
                  PipeMessages.MESSAGE_TRANSFER_FILE_ARG_ERROR_RESULT_STATUS_ARG_E565D9FD,
                  file,
                  resp.getStatus()),
              file.getName());
        }
      }
    }
    return true;
  }

  protected abstract PipeTransferFilePieceReq getTransferSingleFilePieceReq(
      final String fileName, final long position, final byte[] payLoad) throws IOException;

  protected abstract PipeTransferFilePieceReq getTransferMultiFilePieceReq(
      final String fileName, final long position, final byte[] payLoad) throws IOException;

  protected abstract void mayLimitRateAndRecordIO(final long requiredBytes);

  @Override
  public void abortTransfers() {
    final IoTDBSyncClientManager manager = clientManager;
    if (manager != null) {
      manager.abortTransfers();
    }
  }

  @Override
  public void close() {
    if (clientManager != null) {
      clientManager.close();
      clientManager = null;
    }

    super.close();
  }

  @Override
  public void discardReceiverRuntimeSessions() {
    if (clientManager != null) {
      clientManager.discardReceiverRuntimeSessions();
    }
  }

  @Override
  public void discardReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    if (clientManager != null) {
      clientManager.discardReceiverRuntimeSessions(pipeName, creationTime);
    }
  }

  @Override
  public void registerReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    if (clientManager != null) {
      clientManager.registerReceiverRuntimeSessions(pipeName, creationTime);
    }
  }
}
