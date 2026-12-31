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
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapELanguageConstant;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapUdpProtocol;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferSliceReqBuilder;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.pipe.api.annotation.TableModel;
import org.apache.iotdb.pipe.api.annotation.TreeModel;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeConnectorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.LongPredicate;
import java.util.stream.IntStream;
import java.util.zip.CRC32;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_E_LANGUAGE_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_E_LANGUAGE_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_HANDSHAKE_TIMEOUT_MS_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_HANDSHAKE_TIMEOUT_MS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UDP_PACKET_SIZE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_SET;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_UDP_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MAX_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MIN_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_MAX_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_PRIORITY_STRATEGY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_RANDOM_STRATEGY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_ROUND_ROBIN_STRATEGY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_E_LANGUAGE_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_HANDSHAKE_TIMEOUT_MS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_TRANSPORT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_UDP_PACKET_SIZE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY;
import static org.apache.iotdb.commons.utils.BasicStructureSerDeUtil.LONG_LEN;

@TreeModel
@TableModel
public abstract class IoTDBAirGapSink extends IoTDBSink {

  private static final int UDP_ENVELOPE_SIZE = 2 * Integer.BYTES + Long.BYTES;
  private static final int UDP_REQUEST_ID_SIZE = Long.BYTES;
  private static final int UDP_ACK_SIZE = UDP_REQUEST_ID_SIZE + 1;
  private static final int UDP_SLICE_REQUEST_SERIALIZATION_RESERVED_SIZE = 64;

  protected static class AirGapSocket extends Socket {

    private final TEndPoint endPoint;
    private final Object udpSendLock = new Object();
    private DatagramSocket datagramSocket;
    private InetAddress datagramAddress;
    private boolean isUdp;
    private long lastStrictUdpSendNanos;
    private boolean hasSentStrictUdpDatagram;

    public AirGapSocket(final String ip, final int port) {
      this.endPoint = new TEndPoint(ip, port);
    }

    public TEndPoint getEndPoint() {
      return endPoint;
    }

    public void connectUdp(final int timeoutMs) throws IOException {
      datagramAddress = InetAddress.getByName(endPoint.getIp());
      datagramSocket = new DatagramSocket();
      datagramSocket.connect(datagramAddress, endPoint.getPort());
      datagramSocket.setSoTimeout(timeoutMs);
      isUdp = true;
    }

    public InetAddress getDatagramAddress() {
      return datagramAddress;
    }

    public DatagramSocket getDatagramSocket() {
      return datagramSocket;
    }

    public boolean isUdp() {
      return isUdp;
    }

    @Override
    public boolean isConnected() {
      return isUdp
          ? datagramSocket != null && datagramSocket.isConnected() && !datagramSocket.isClosed()
          : super.isConnected();
    }

    @Override
    public synchronized void setSoTimeout(final int timeout) throws SocketException {
      if (isUdp && datagramSocket != null) {
        synchronized (udpSendLock) {
          datagramSocket.setSoTimeout(timeout);
        }
      } else {
        super.setSoTimeout(timeout);
      }
    }

    @Override
    public synchronized void close() throws IOException {
      if (datagramSocket != null) {
        datagramSocket.close();
      }
      super.close();
    }

    @Override
    public String toString() {
      return "AirGapSocket{"
          + "endPoint="
          + endPoint
          + ", transport="
          + (isUdp ? "udp" : "tcp")
          + "} ("
          + super.toString()
          + ")";
    }
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBAirGapSink.class);

  protected static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();

  protected final List<AirGapSocket> sockets = new CopyOnWriteArrayList<>();
  protected final List<Boolean> isSocketAlive = new ArrayList<>();
  private long lastCheckClientStatusTimestamp = 0L;

  private LoadBalancer loadBalancer;
  private long currentClientIndex = 0;

  private int handshakeTimeoutMs;

  private boolean eLanguageEnable;
  private boolean useUdpTransport;
  private boolean strictUnidirectional;
  private int udpPacketSizeInBytes;
  private long strictUdpSendIntervalNanos;
  private int udpRequestCopyCount = CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_DEFAULT_VALUE;

  // The air gap connector does not use clientManager thus we put handshake type here
  protected boolean supportModsIfIsDataNodeReceiver = true;

  private final Map<TEndPoint, Long> failLogTimes = new HashMap<>();
  private final AtomicLong udpRequestIdGenerator =
      new AtomicLong(ThreadLocalRandom.current().nextLong(Long.MAX_VALUE));

  @Override
  public void validate(final PipeParameterValidator validator) throws Exception {
    super.validate(validator);

    final PipeParameters parameters = validator.getParameters();
    final String airGapTransport =
        parameters
            .getStringOrDefault(
                Arrays.asList(CONNECTOR_AIR_GAP_TRANSPORT_KEY, SINK_AIR_GAP_TRANSPORT_KEY),
                CONNECTOR_AIR_GAP_TRANSPORT_DEFAULT_VALUE)
            .trim()
            .toLowerCase();
    validator.validate(
        arg -> CONNECTOR_AIR_GAP_TRANSPORT_SET.contains(airGapTransport),
        String.format(
            PipeMessages.MESSAGE_AIR_GAP_TRANSPORT_SHOULD_BE_ONE_OF_ARG_BUT_GOT_ARG_A32FE833,
            CONNECTOR_AIR_GAP_TRANSPORT_SET,
            airGapTransport),
        airGapTransport);

    validator
        .validateAttributeValueRange(
            CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, true, "true", "false")
        .validateAttributeValueRange(SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, true, "true", "false")
        .validate(
            arg ->
                !parameters.getBooleanOrDefault(
                        Arrays.asList(
                            CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY,
                            SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY),
                        CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_DEFAULT_VALUE)
                    || CONNECTOR_AIR_GAP_TRANSPORT_UDP_VALUE.equals(airGapTransport),
            PipeMessages.EXCEPTION_STRICTLY_UNIDIRECTIONAL_AIR_GAP_TRANSPORT_REQUIRES_UDP_78921AF9,
            airGapTransport);

    final int packetSize =
        parameters.getIntOrDefault(
            Arrays.asList(CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, SINK_AIR_GAP_UDP_PACKET_SIZE_KEY),
            CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_DEFAULT_VALUE);
    validator.validate(
        arg ->
            packetSize >= CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MIN_VALUE
                && packetSize <= CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MAX_VALUE,
        String.format(
            PipeMessages
                .MESSAGE_UDP_PACKET_SIZE_SHOULD_BE_IN_THE_RANGE_ARG_ARG_BUT_GOT_ARG_8FE01537,
            CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MIN_VALUE,
            CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_MAX_VALUE,
            packetSize),
        packetSize);
    final int sendIntervalMs =
        parameters.getIntOrDefault(
            Arrays.asList(
                CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY, SINK_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY),
            CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_DEFAULT_VALUE);
    validator.validate(
        arg -> sendIntervalMs >= 0,
        String.format(
            PipeMessages.EXCEPTION_UDP_SEND_INTERVAL_MUST_BE_NON_NEGATIVE_BUT_GOT_ARG_36D41687,
            sendIntervalMs),
        sendIntervalMs);
    final String[] requestCopyCountValues =
        IntStream.rangeClosed(1, CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_MAX_VALUE)
            .mapToObj(String::valueOf)
            .toArray(String[]::new);
    validator
        .validateAttributeValueRange(
            CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY, true, requestCopyCountValues)
        .validateAttributeValueRange(
            SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY, true, requestCopyCountValues);
  }

  protected static int getUdpRequestCopyCount(final PipeParameters parameters) {
    return parameters.getIntOrDefault(
        Arrays.asList(
            CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY, SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY),
        CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_DEFAULT_VALUE);
  }

  @Override
  public void customize(
      final PipeParameters parameters, final PipeConnectorRuntimeConfiguration configuration)
      throws Exception {
    super.customize(parameters, configuration);

    for (int i = 0; i < nodeUrls.size(); i++) {
      isSocketAlive.add(false);
      sockets.add(null);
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

    handshakeTimeoutMs =
        parameters.getIntOrDefault(
            Arrays.asList(
                CONNECTOR_AIR_GAP_HANDSHAKE_TIMEOUT_MS_KEY, SINK_AIR_GAP_HANDSHAKE_TIMEOUT_MS_KEY),
            CONNECTOR_AIR_GAP_HANDSHAKE_TIMEOUT_MS_DEFAULT_VALUE);
    LOGGER.info(PipeMessages.AIR_GAP_CUSTOMIZED_HANDSHAKE_TIMEOUT, handshakeTimeoutMs);

    eLanguageEnable =
        parameters.getBooleanOrDefault(
            Arrays.asList(
                CONNECTOR_AIR_GAP_E_LANGUAGE_ENABLE_KEY, SINK_AIR_GAP_E_LANGUAGE_ENABLE_KEY),
            CONNECTOR_AIR_GAP_E_LANGUAGE_ENABLE_DEFAULT_VALUE);
    LOGGER.info(PipeMessages.AIR_GAP_CUSTOMIZED_E_LANGUAGE, eLanguageEnable);

    useUdpTransport =
        CONNECTOR_AIR_GAP_TRANSPORT_UDP_VALUE.equals(
            parameters
                .getStringOrDefault(
                    Arrays.asList(CONNECTOR_AIR_GAP_TRANSPORT_KEY, SINK_AIR_GAP_TRANSPORT_KEY),
                    CONNECTOR_AIR_GAP_TRANSPORT_DEFAULT_VALUE)
                .trim()
                .toLowerCase());
    strictUnidirectional =
        parameters.getBooleanOrDefault(
            Arrays.asList(
                CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY,
                SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY),
            CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_DEFAULT_VALUE);
    if (strictUnidirectional) {
      LOGGER.warn(
          PipeMessages
              .LOG_STRICTLY_UNIDIRECTIONAL_UDP_TRANSPORT_IS_ENABLED_REQUESTS_ARE_SENT_WITHOUT_ACKNOWLEDGEMENTS_DELIVERY_AND_RECEIVER_ERRORS_CANNOT_BE_CONFIRMED_0A2F4382);
    }
    udpPacketSizeInBytes =
        parameters.getIntOrDefault(
            Arrays.asList(CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, SINK_AIR_GAP_UDP_PACKET_SIZE_KEY),
            strictUnidirectional
                ? CONNECTOR_AIR_GAP_STRICT_UDP_PACKET_SIZE_DEFAULT_VALUE
                : CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_DEFAULT_VALUE);
    strictUdpSendIntervalNanos =
        TimeUnit.MILLISECONDS.toNanos(
            parameters.getIntOrDefault(
                Arrays.asList(
                    CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY,
                    SINK_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY),
                CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_DEFAULT_VALUE));
    udpRequestCopyCount = getUdpRequestCopyCount(parameters);
    LOGGER.info(
        PipeMessages.LOG_AIR_GAP_TRANSPORT_IS_ARG_UDP_PACKET_SIZE_IS_ARG_BYTES_61CDFC29,
        useUdpTransport ? "udp" : "tcp",
        udpPacketSizeInBytes);
  }

  @Override
  @SuppressWarnings("java:S2095")
  public void handshake() throws Exception {
    if (System.currentTimeMillis() - lastCheckClientStatusTimestamp
        < PipeConfig.getInstance().getPipeCheckAllSyncClientLiveTimeIntervalMs()) {
      for (int i = 0; i < sockets.size(); i++) {
        if (Boolean.TRUE.equals(isSocketAlive.get(i))) {
          return;
        }
      }
    }

    for (int i = 0; i < sockets.size(); i++) {
      if (Boolean.TRUE.equals(isSocketAlive.get(i))) {
        continue;
      }

      final String ip = nodeUrls.get(i).getIp();
      final int port = nodeUrls.get(i).getPort();

      // Close the socket if necessary
      if (sockets.get(i) != null) {
        try {
          sockets.set(i, null).close();
        } catch (final Exception e) {
          LOGGER.warn(PipeMessages.FAILED_TO_CLOSE_SOCKET, ip, port, e.getMessage());
        }
      }

      final AirGapSocket socket = new AirGapSocket(ip, port);

      try {
        if (useUdpTransport) {
          socket.connectUdp(handshakeTimeoutMs);
        } else {
          socket.connect(new InetSocketAddress(ip, port), handshakeTimeoutMs);
          socket.setKeepAlive(true);
        }
        sockets.set(i, socket);
        LOGGER.debug(PipeMessages.CONNECTED_TO_TARGET_SERVER, ip, port);
        failLogTimes.remove(nodeUrls.get(i));
      } catch (final Exception e) {
        final TEndPoint endPoint = nodeUrls.get(i);
        final long currentTimeMillis = System.currentTimeMillis();
        final Long lastFailLogTime = failLogTimes.get(endPoint);
        if (lastFailLogTime == null || currentTimeMillis - lastFailLogTime > 60000) {
          failLogTimes.put(endPoint, currentTimeMillis);
          LOGGER.warn(PipeMessages.FAILED_TO_CONNECT_TO_TARGET, ip, port, e.getMessage());
        }
        continue;
      }

      try {
        sendHandshakeReq(socket);
        isSocketAlive.set(i, true);
      } catch (Exception e) {
        PipeLogger.log(
            LOGGER::warn,
            PipeMessages.HANDSHAKE_ERROR_RECEIVING_END,
            ErrorHandlingCommonUtils.getRootCause(e).toString());
      }
    }

    for (int i = 0; i < sockets.size(); i++) {
      if (Boolean.TRUE.equals(isSocketAlive.get(i))) {
        lastCheckClientStatusTimestamp = System.currentTimeMillis();
        return;
      }
    }
    throw new PipeConnectionException(
        String.format(PipeMessages.ALL_TARGET_SERVERS_NOT_AVAILABLE, nodeUrls));
  }

  protected void sendHandshakeReq(final AirGapSocket socket) throws IOException {
    socket.setSoTimeout(handshakeTimeoutMs);
    // Try to handshake by PipeTransferHandshakeV2Req. If failed, retry to handshake by
    // PipeTransferHandshakeV1Req. If failed again, throw PipeConnectionException.
    if (!send(socket, generateHandShakeV2Payload())) {
      supportModsIfIsDataNodeReceiver = false;
      if (!send(socket, generateHandShakeV1Payload())) {
        throw new PipeConnectionException(
            String.format(PipeMessages.HANDSHAKE_ERROR_WITH_TARGET, socket.getEndPoint()));
      }
    } else {
      supportModsIfIsDataNodeReceiver = true;
    }
    socket.setSoTimeout(PIPE_CONFIG.getPipeSinkTransferTimeoutMs());
    if (strictUnidirectional) {
      LOGGER.debug(
          PipeMessages
              .LOG_AIR_GAP_HANDSHAKE_REQUEST_SENT_ON_SOCKET_ARG_WITHOUT_WAITING_FOR_ACKNOWLEDGEMENT_E1ECD582,
          socket);
    } else {
      LOGGER.info(PipeMessages.HANDSHAKE_SUCCESS_SOCKET, socket);
    }
  }

  protected abstract byte[] generateHandShakeV1Payload() throws IOException;

  protected abstract byte[] generateHandShakeV2Payload() throws IOException;

  @Override
  public void heartbeat() {
    try {
      handshake();
    } catch (final Exception e) {
      LOGGER.warn(PipeMessages.FAILED_TO_RECONNECT, e.getMessage(), e);
    }
  }

  protected void transferFilePieces(
      final String pipeName,
      final long creationTime,
      final File file,
      final AirGapSocket socket,
      final boolean isMultiFile)
      throws PipeException, IOException {
    final int readFileBufferSize = PipeConfig.getInstance().getPipeSinkReadFileBufferSize();
    final byte[] readBuffer = new byte[readFileBufferSize];
    long position = 0;
    try (final RandomAccessFile reader = new RandomAccessFile(file, "r")) {
      while (true) {
        if (!PipeEndPointRateLimiter.isPipeAlive(pipeName, creationTime)) {
          return;
        }
        final int readLength = reader.read(readBuffer);
        if (readLength == -1) {
          break;
        }
        mayLimitRateAndRecordIO(readLength);

        final byte[] payload =
            readLength == readFileBufferSize
                ? readBuffer
                : Arrays.copyOfRange(readBuffer, 0, readLength);
        if (!send(
            pipeName,
            creationTime,
            socket,
            isMultiFile
                ? getTransferMultiFilePieceBytes(file.getName(), position, payload)
                : getTransferSingleFilePieceBytes(file.getName(), position, payload))) {
          final String errorMessage =
              String.format(
                  PipeMessages.MESSAGE_TRANSFER_FILE_ARG_ERROR_SOCKET_ARG_E5731EE7, file, socket);
          if (mayNeedHandshakeWhenFail()) {
            // Send handshake because we don't know whether the receiver side configNode
            // has set up a new one
            sendHandshakeReq(socket);
          }
          receiverStatusHandler.handle(
              new TSStatus(TSStatusCode.PIPE_RECEIVER_USER_CONFLICT_EXCEPTION.getStatusCode())
                  .setMessage(errorMessage),
              errorMessage,
              file.toString());
        } else {
          position += readLength;
        }
      }
    }
  }

  protected abstract void mayLimitRateAndRecordIO(final long requiredBytes);

  protected abstract boolean mayNeedHandshakeWhenFail();

  protected abstract byte[] getTransferSingleFilePieceBytes(
      final String fileName, final long position, final byte[] payLoad) throws IOException;

  protected abstract byte[] getTransferMultiFilePieceBytes(
      final String fileName, final long position, final byte[] payLoad) throws IOException;

  protected int nextSocketIndex() throws IOException {
    final int socketIndex = loadBalancer.nextSocketIndex();
    if (strictUnidirectional) {
      // There is no feedback when a receiver restarts or its idle session expires. Re-establish
      // the session before each event, never between the pieces/slices of the same file/request.
      try {
        sendHandshakeReq(sockets.get(socketIndex));
      } catch (final IOException e) {
        isSocketAlive.set(socketIndex, false);
        throw e;
      }
    }
    return socketIndex;
  }

  protected int nextSocketIndex(final boolean shouldRefreshReceiverSession) throws IOException {
    return shouldRefreshReceiverSession ? nextSocketIndex() : loadBalancer.nextSocketIndex();
  }

  protected boolean send(
      final String pipeName, final long creationTime, final AirGapSocket socket, byte[] bytes)
      throws IOException {
    bytes = compressIfNeeded(bytes);
    return sendBytesWithRateLimitCheck(
        socket,
        bytes,
        size ->
            rateLimitIfNeededAndCheckPipeAlive(pipeName, creationTime, socket.getEndPoint(), size));
  }

  protected boolean sendBytes(final AirGapSocket socket, final byte[] bytes) throws IOException {
    return sendBytes(socket, bytes, IoTDBAirGapSink::ignoreRateLimit);
  }

  private static void ignoreRateLimit(final long ignoredBytes) {}

  protected boolean sendBytes(final AirGapSocket socket, byte[] bytes, final LongConsumer rateLimit)
      throws IOException {
    return sendBytesWithRateLimitCheck(
        socket,
        bytes,
        size -> {
          rateLimit.accept(size);
          return true;
        });
  }

  protected boolean sendBytesWithRateLimitCheck(
      final AirGapSocket socket, byte[] bytes, final LongPredicate rateLimit) throws IOException {
    if (socket.isUdp()) {
      // The UDP send paths evaluate the rate-limit / pipe-alive predicate before touching the
      // socket, so a dropped Pipe is discarded instead of failing on a closed socket.
      return sendBytesByUdp(socket, bytes, rateLimit);
    }

    if (!rateLimit.test(bytes.length)) {
      // A dropped Pipe is intentionally discarded, not a receiver error.
      return true;
    }
    checkSocketConnected(socket);

    final BufferedOutputStream outputStream = new BufferedOutputStream(socket.getOutputStream());
    bytes = enrichWithLengthAndChecksum(bytes);
    outputStream.write(eLanguageEnable ? enrichWithELanguage(bytes) : bytes);
    outputStream.flush();

    final byte[] response = new byte[1];
    new DataInputStream(socket.getInputStream()).readFully(response);
    return Arrays.equals(AirGapOneByteResponse.OK, response);
  }

  private static void checkSocketConnected(final AirGapSocket socket) throws SocketException {
    if (!socket.isConnected()) {
      throw new SocketException(
          String.format(
              PipeMessages.EXCEPTION_SOCKET_ARG_CLOSED_WILL_TRY_HANDSHAKE_02562BF1, socket));
    }
  }

  private boolean sendBytesByUdp(
      final AirGapSocket socket, final byte[] bytes, final LongPredicate rateLimit)
      throws IOException {
    synchronized (socket.udpSendLock) {
      final TPipeTransferReq request = toTPipeTransferReq(bytes);
      final int payloadSizeLimit = getUdpPayloadSizeLimit();
      final boolean sliced = Byte.BYTES + Short.BYTES + request.body.remaining() > payloadSizeLimit;
      final int sliceBodySizeLimit =
          payloadSizeLimit - UDP_SLICE_REQUEST_SERIALIZATION_RESERVED_SIZE;
      if (sliced && sliceBodySizeLimit <= 0) {
        throw new IOException(
            String.format(
                PipeMessages
                    .EXCEPTION_AIR_GAP_UDP_PACKET_SIZE_ARG_IS_TOO_SMALL_TO_TRANSFER_SLICED_REQUESTS_722B32AB,
                udpPacketSizeInBytes));
      }
      final long sliceOrderId = sliced ? nextUdpSliceOrderId() : 0;
      return sendUdpRequests(socket, request, sliceOrderId, sliceBodySizeLimit, sliced, rateLimit);
    }
  }

  private boolean sendUdpRequests(
      final AirGapSocket socket,
      final TPipeTransferReq request,
      final long sliceOrderId,
      final int sliceBodySizeLimit,
      final boolean sliced,
      final LongPredicate rateLimit)
      throws IOException {
    final int requestCount =
        sliced ? PipeTransferSliceReqBuilder.getSliceCount(request, sliceBodySizeLimit) : 1;
    final long firstRequestId = udpRequestIdGenerator.getAndAdd(requestCount) + 1;
    final int copyRounds = strictUnidirectional ? udpRequestCopyCount : 1;
    for (int copyIndex = 0; copyIndex < copyRounds; copyIndex++) {
      for (int requestIndex = 0; requestIndex < requestCount; requestIndex++) {
        final TPipeTransferReq datagramRequest =
            sliced
                ? PipeTransferSliceReqBuilder.buildSliceReq(
                    request, sliceOrderId, requestIndex, requestCount, sliceBodySizeLimit)
                : request;
        final long requestId =
            ((firstRequestId + requestIndex) & Long.MAX_VALUE)
                | (strictUnidirectional ? AirGapUdpProtocol.NO_ACK_REQUEST_ID_MASK : 0);
        if (!sendOneDatagram(socket, datagramRequest, requestId, rateLimit)) {
          return false;
        }
      }
    }
    return true;
  }

  private long nextUdpSliceOrderId() {
    long orderId;
    do {
      orderId = Long.MIN_VALUE | udpRequestIdGenerator.incrementAndGet();
    } while ((int) orderId == -1);
    return orderId;
  }

  private boolean sendOneDatagram(
      final AirGapSocket socket,
      final TPipeTransferReq request,
      final long requestId,
      final LongPredicate rateLimit)
      throws IOException {
    final byte[] datagramBytes = createUdpDatagram(request, requestId);
    final DatagramSocket datagramSocket = socket.getDatagramSocket();
    final DatagramPacket requestPacket =
        new DatagramPacket(
            datagramBytes,
            datagramBytes.length,
            socket.getDatagramAddress(),
            socket.getEndPoint().getPort());

    if (strictUnidirectional) {
      return sendStrictUdpDatagram(socket, datagramSocket, requestPacket, rateLimit);
    }
    return sendUdpDatagramWithAck(
        socket, datagramSocket, requestPacket, requestId, datagramBytes.length, rateLimit);
  }

  private byte[] createUdpDatagram(final TPipeTransferReq request, final long requestId)
      throws IOException {
    final ByteBuffer body = request.body.duplicate();
    final int requestSize = Byte.BYTES + Short.BYTES + body.remaining();
    final int eLanguageSize =
        eLanguageEnable
            ? AirGapELanguageConstant.E_LANGUAGE_PREFIX.length
                + AirGapELanguageConstant.E_LANGUAGE_SUFFIX.length
            : 0;
    final int datagramSize = UDP_REQUEST_ID_SIZE + UDP_ENVELOPE_SIZE + requestSize + eLanguageSize;
    if (datagramSize > udpPacketSizeInBytes) {
      throw new IOException(
          String.format(
              PipeMessages
                  .EXCEPTION_AIR_GAP_UDP_DATAGRAM_SIZE_ARG_EXCEEDS_CONFIGURED_PACKET_SIZE_ARG_559D0654,
              datagramSize,
              udpPacketSizeInBytes));
    }

    final CRC32 crc32 = new CRC32();
    crc32.update(request.version);
    crc32.update((request.type >>> Byte.SIZE) & 0xFF);
    crc32.update(request.type & 0xFF);
    crc32.update(body.duplicate());

    final ByteBuffer datagramBuffer = ByteBuffer.allocate(datagramSize).putLong(requestId);
    if (eLanguageEnable) {
      datagramBuffer.put(AirGapELanguageConstant.E_LANGUAGE_PREFIX);
    }
    datagramBuffer
        .putInt(requestSize + Long.BYTES)
        .putInt(requestSize + Long.BYTES)
        .putLong(crc32.getValue())
        .put(request.version)
        .putShort(request.type)
        .put(body);
    if (eLanguageEnable) {
      datagramBuffer.put(AirGapELanguageConstant.E_LANGUAGE_SUFFIX);
    }
    return datagramBuffer.array();
  }

  private boolean sendStrictUdpDatagram(
      final AirGapSocket socket,
      final DatagramSocket datagramSocket,
      final DatagramPacket requestPacket,
      final LongPredicate rateLimit)
      throws IOException {
    if (!rateLimit.test(requestPacket.getLength())) {
      return true;
    }
    checkSocketConnected(socket);
    if (strictUdpSendIntervalNanos > 0) {
      // No ACK supplies backpressure on a one-way link. Space all datagrams, including
      // consecutive slices of a large request, so a single event cannot flood the socket.
      waitForStrictUdpSend(socket);
      socket.lastStrictUdpSendNanos = System.nanoTime();
      socket.hasSentStrictUdpDatagram = true;
    }
    // This only confirms a local send. A one-way link cannot report delivery or remote errors.
    datagramSocket.send(requestPacket);
    return true;
  }

  private void waitForStrictUdpSend(final AirGapSocket socket) throws IOException {
    if (!socket.hasSentStrictUdpDatagram) {
      return;
    }
    long remainingNanos =
        strictUdpSendIntervalNanos - (System.nanoTime() - socket.lastStrictUdpSendNanos);
    while (remainingNanos > 0) {
      try {
        TimeUnit.NANOSECONDS.sleep(remainingNanos);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        final InterruptedIOException exception = new InterruptedIOException(e.getMessage());
        exception.initCause(e);
        throw exception;
      }
      remainingNanos =
          strictUdpSendIntervalNanos - (System.nanoTime() - socket.lastStrictUdpSendNanos);
    }
  }

  private boolean sendUdpDatagramWithAck(
      final AirGapSocket socket,
      final DatagramSocket datagramSocket,
      final DatagramPacket requestPacket,
      final long requestId,
      final int datagramSize,
      final LongPredicate rateLimit)
      throws IOException {
    long startTimeNanos = System.nanoTime();
    int originalTimeoutMs = -1;
    int attempts = 0;
    long timeoutNanos = 0;
    try {
      for (int attempt = 1; ; attempt++) {
        final long beforeRateLimitNanos = System.nanoTime();
        if (!rateLimit.test(datagramSize)) {
          return true;
        }
        startTimeNanos += System.nanoTime() - beforeRateLimitNanos;
        if (originalTimeoutMs < 0) {
          // The pipe-alive check above runs before this connectivity guard, so a dropped Pipe is
          // discarded instead of failing on a closed socket.
          checkSocketConnected(socket);
          originalTimeoutMs = datagramSocket.getSoTimeout();
          attempts = Math.max(1, Math.min(udpRequestCopyCount, originalTimeoutMs));
          timeoutNanos = TimeUnit.MILLISECONDS.toNanos(originalTimeoutMs);
        }
        datagramSocket.send(requestPacket);
        final long deadlineNanos =
            originalTimeoutMs == 0
                ? Long.MAX_VALUE
                : startTimeNanos + timeoutNanos * attempt / attempts;
        try {
          return receiveUdpAck(datagramSocket, requestId, deadlineNanos);
        } catch (final SocketTimeoutException e) {
          if (attempt == attempts) {
            throw e;
          }
        }
      }
    } finally {
      if (originalTimeoutMs >= 0) {
        datagramSocket.setSoTimeout(originalTimeoutMs);
      }
    }
  }

  private boolean receiveUdpAck(
      final DatagramSocket datagramSocket, final long requestId, final long deadlineNanos)
      throws IOException {
    // One extra byte lets us detect datagrams that receive() would otherwise silently truncate.
    final byte[] response = new byte[UDP_ACK_SIZE + 1];
    final DatagramPacket responsePacket = new DatagramPacket(response, response.length);
    while (true) {
      if (deadlineNanos != Long.MAX_VALUE) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
          throw new SocketTimeoutException(
              PipeMessages.EXCEPTION_TIMED_OUT_WAITING_FOR_THE_MATCHING_AIR_GAP_ACK_DD2F3706);
        }
        datagramSocket.setSoTimeout(
            (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
      }

      responsePacket.setLength(response.length);
      datagramSocket.receive(responsePacket);
      if (responsePacket.getLength() != UDP_ACK_SIZE) {
        continue;
      }

      final ByteBuffer responseBuffer = ByteBuffer.wrap(response, 0, responsePacket.getLength());
      if (responseBuffer.getLong() == requestId) {
        return responseBuffer.get() == AirGapOneByteResponse.OK[0];
      }
    }
  }

  private int getUdpPayloadSizeLimit() {
    return udpPacketSizeInBytes
        - UDP_ENVELOPE_SIZE
        - UDP_REQUEST_ID_SIZE
        - (eLanguageEnable
            ? AirGapELanguageConstant.E_LANGUAGE_PREFIX.length
                + AirGapELanguageConstant.E_LANGUAGE_SUFFIX.length
            : 0);
  }

  private TPipeTransferReq toTPipeTransferReq(final byte[] requestBytes) {
    final ByteBuffer byteBuffer = ByteBuffer.wrap(requestBytes);
    final TPipeTransferReq request = new TPipeTransferReq();
    request.version = ReadWriteIOUtils.readByte(byteBuffer);
    request.type = ReadWriteIOUtils.readShort(byteBuffer);
    request.body = byteBuffer.slice();
    return request;
  }

  protected boolean send(final AirGapSocket socket, final byte[] bytes) throws IOException {
    return send(null, 0, socket, bytes);
  }

  private byte[] enrichWithLengthAndChecksum(final byte[] bytes) {
    // Length of checksum and bytes payload
    final byte[] length = BytesUtils.intToBytes(bytes.length + LONG_LEN);

    final CRC32 crc32 = new CRC32();
    crc32.update(bytes, 0, bytes.length);

    // Double length as simple checksum
    return BytesUtils.concatByteArrayList(
        Arrays.asList(length, length, BytesUtils.longToBytes(crc32.getValue()), bytes));
  }

  private byte[] enrichWithELanguage(final byte[] bytes) {
    return BytesUtils.concatByteArrayList(
        Arrays.asList(
            AirGapELanguageConstant.E_LANGUAGE_PREFIX,
            bytes,
            AirGapELanguageConstant.E_LANGUAGE_SUFFIX));
  }

  @Override
  public void abortTransfers() {
    final List<AirGapSocket> activeSockets = new ArrayList<>(sockets);
    for (int i = 0; i < activeSockets.size(); ++i) {
      final AirGapSocket socket = activeSockets.get(i);
      if (socket == null) {
        continue;
      }

      try {
        socket.close();
      } catch (final Exception e) {
        LOGGER.warn(PipeMessages.FAILED_TO_CLOSE_CLIENT, i, e);
      }
    }
  }

  @Override
  public void close() {
    for (int i = 0; i < sockets.size(); ++i) {
      try {
        if (sockets.get(i) != null) {
          sockets.set(i, null).close();
        }
      } catch (final Exception e) {
        LOGGER.warn(PipeMessages.FAILED_TO_CLOSE_CLIENT, i, e);
      } finally {
        isSocketAlive.set(i, false);
      }
    }

    super.close();
  }

  /////////////////////// Strategies for load balance //////////////////////////

  private interface LoadBalancer {
    int nextSocketIndex();
  }

  private class RoundRobinLoadBalancer implements LoadBalancer {
    @Override
    public int nextSocketIndex() {
      final int socketSize = sockets.size();
      // Round-robin, find the next alive client
      for (int tryCount = 0; tryCount < socketSize; ++tryCount) {
        final int clientIndex = (int) (currentClientIndex++ % socketSize);
        if (Boolean.TRUE.equals(isSocketAlive.get(clientIndex))) {
          return clientIndex;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_SOCKETS_DEAD);
    }
  }

  private class RandomLoadBalancer implements LoadBalancer {
    @Override
    public int nextSocketIndex() {
      final int socketSize = sockets.size();
      final int clientIndex = (int) (Math.random() * socketSize);
      if (Boolean.TRUE.equals(isSocketAlive.get(clientIndex))) {
        return clientIndex;
      }

      // Random, find the next alive client
      for (int tryCount = 0; tryCount < socketSize - 1; ++tryCount) {
        final int nextClientIndex = (clientIndex + tryCount + 1) % socketSize;
        if (Boolean.TRUE.equals(isSocketAlive.get(nextClientIndex))) {
          return nextClientIndex;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_SOCKETS_DEAD);
    }
  }

  private class PriorityLoadBalancer implements LoadBalancer {
    @Override
    public int nextSocketIndex() {
      // Priority, find the first alive client
      final int socketSize = sockets.size();
      for (int i = 0; i < socketSize; ++i) {
        if (Boolean.TRUE.equals(isSocketAlive.get(i))) {
          return i;
        }
      }

      throw new PipeConnectionException(PipeMessages.ALL_SOCKETS_DEAD);
    }
  }
}
