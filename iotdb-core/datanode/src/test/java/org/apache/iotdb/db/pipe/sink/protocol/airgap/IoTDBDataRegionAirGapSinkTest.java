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

package org.apache.iotdb.db.pipe.sink.protocol.airgap;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSinkRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapUdpProtocol;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBatchReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;
import java.util.zip.CRC32;

public class IoTDBDataRegionAirGapSinkTest {
  @Test
  public void testStrictUdpDefaultPacketSizeAndExplicitOverrides() throws Exception {
    for (final String packetSizeKey :
        Arrays.asList(
            null,
            PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY,
            PipeSinkConstant.SINK_AIR_GAP_UDP_PACKET_SIZE_KEY)) {
      try (final DatagramSocket receiverSocket = new DatagramSocket(0);
          final UdpTestingIoTDBDataRegionAirGapSink sink =
              new UdpTestingIoTDBDataRegionAirGapSink()) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(PipeSinkConstant.SINK_AIR_GAP_TRANSPORT_KEY, "udp");
        parameters
            .getAttribute()
            .put(PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, "true");
        if (packetSizeKey != null) {
          parameters.getAttribute().put(packetSizeKey, "4096");
        }
        sink.validate(new PipeParameterValidator(parameters));
        sink.customize(
            parameters,
            new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));

        final byte[] request = new byte[2500];
        request[0] = 1;
        request[2] = (byte) PipeRequestType.TRANSFER_TABLET_RAW.getType();
        Assert.assertTrue(sink.sendUdp(receiverSocket.getLocalPort(), request));
        receiverSocket.setSoTimeout(1000);
        final int packetCount = packetSizeKey == null ? 2 : 1;
        for (int i = 0; i < packetCount; i++) {
          final byte[] buffer = new byte[4097];
          final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
          receiverSocket.receive(packet);
          Assert.assertTrue(packet.getLength() <= (packetSizeKey == null ? 1400 : 4096));
          Assert.assertEquals(
              packetSizeKey == null
                  ? PipeRequestType.TRANSFER_SLICE.getType()
                  : PipeRequestType.TRANSFER_TABLET_RAW.getType(),
              decodeAirGapDatagram(buffer, packet.getLength()).type);
        }
      }
    }
  }

  @Test
  public void testStrictUdpSendIntervalIsValidatedAndAppliedToEverySlice() throws Exception {
    for (final String key :
        Arrays.asList(
            PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY,
            PipeSinkConstant.SINK_AIR_GAP_UDP_SEND_INTERVAL_MS_KEY)) {
      try (final DatagramSocket receiverSocket = new DatagramSocket(0);
          final UdpTestingIoTDBDataRegionAirGapSink sink =
              new UdpTestingIoTDBDataRegionAirGapSink()) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
        parameters
            .getAttribute()
            .put(PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, "true");
        parameters
            .getAttribute()
            .put(PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, "1024");
        parameters.getAttribute().put(key, "-1");
        Assert.assertThrows(
            PipeParameterNotValidException.class,
            () -> sink.validate(new PipeParameterValidator(parameters)));
        parameters.getAttribute().put(key, "20");
        sink.validate(new PipeParameterValidator(parameters));
        sink.customize(
            parameters,
            new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
        final byte[] request = new byte[2500];
        request[0] = 1;
        request[2] = (byte) 13;
        final long start = System.nanoTime();
        Assert.assertTrue(sink.sendUdp(receiverSocket.getLocalPort(), request));
        Assert.assertTrue(
            System.nanoTime() - start >= java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(40));
        receiverSocket.setSoTimeout(1000);
        for (int i = 0; i < 3; i++) {
          final byte[] buffer = new byte[1024];
          final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
          receiverSocket.receive(packet);
        }
      }
    }
  }

  @Test
  public void testStrictUnidirectionalRequiresUdpAndBooleanValue() throws Exception {
    try (final IoTDBDataRegionAirGapSink sink = new IoTDBDataRegionAirGapSink()) {
      for (final String key :
          Arrays.asList(
              PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY,
              PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY)) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(key, "true");
        Assert.assertThrows(
            PipeParameterNotValidException.class,
            () -> sink.validate(new PipeParameterValidator(parameters)));
        parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
        sink.validate(new PipeParameterValidator(parameters));
        parameters.getAttribute().put(key, "invalid");
        Assert.assertThrows(
            PipeParameterNotValidException.class,
            () -> sink.validate(new PipeParameterValidator(parameters)));
      }
    }
  }

  @Test
  public void testUdpRequestCopyCountAcceptsConnectorAndSinkKeys() throws Exception {
    try (final IoTDBDataRegionAirGapSink sink = new IoTDBDataRegionAirGapSink()) {
      for (final String key :
          Arrays.asList(
              PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY,
              PipeSinkConstant.SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY)) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(key, "2");
        sink.validate(new PipeParameterValidator(parameters));
      }
    }
  }

  @Test
  public void testStrictUnidirectionalUdpSendsAllSlicesWithoutAcknowledgements() throws Exception {
    for (final String key :
        Arrays.asList(
            PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY,
            PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY)) {
      try (final DatagramSocket receiverSocket = new DatagramSocket(0);
          final UdpTestingIoTDBDataRegionAirGapSink sink =
              new UdpTestingIoTDBDataRegionAirGapSink()) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
        parameters
            .getAttribute()
            .put(PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, "1024");
        parameters.getAttribute().put(key, "true");
        final String requestCopyCountKey =
            PipeSinkConstant.CONNECTOR_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY.equals(key)
                ? PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY
                : PipeSinkConstant.SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY;
        parameters.getAttribute().put(requestCopyCountKey, "1");
        sink.validate(new PipeParameterValidator(parameters));
        sink.customize(
            parameters,
            new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));

        final byte[] request = new byte[2500];
        request[0] = 1;
        request[2] = (byte) PipeRequestType.TRANSFER_TABLET_RAW.getType();
        // Nothing receives or acknowledges until sendUdp has returned.
        Assert.assertTrue(sink.sendUdp(receiverSocket.getLocalPort(), request));

        receiverSocket.setSoTimeout(1000);
        long firstRequestId = -1L;
        for (int i = 0; i < 3; i++) {
          final byte[] buffer = new byte[1025];
          final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
          receiverSocket.receive(packet);
          Assert.assertTrue(packet.getLength() <= 1024);
          final long requestId = ByteBuffer.wrap(buffer).getLong();
          final long requestSequence = requestId & Long.MAX_VALUE;
          Assert.assertEquals(AirGapUdpProtocol.NO_ACK_REQUEST_ID_MASK, requestId & Long.MIN_VALUE);
          if (i == 0) {
            firstRequestId = requestSequence;
          }
          Assert.assertEquals((firstRequestId + i) & Long.MAX_VALUE, requestSequence);
          Assert.assertEquals(
              PipeRequestType.TRANSFER_SLICE.getType(),
              decodeAirGapDatagram(buffer, packet.getLength()).type);
        }
      }
    }
  }

  @Test
  public void testStrictUnidirectionalHandshakeIsRefreshedBeforeEachEvent() throws Exception {
    try (final DatagramSocket receiverSocket = new DatagramSocket(0);
        final UdpTestingIoTDBDataRegionAirGapSink sink =
            new UdpTestingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
      parameters
          .getAttribute()
          .put(PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, "true");
      parameters.getAttribute().put(PipeSinkConstant.SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY, "1");
      parameters
          .getAttribute()
          .put(
              PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY,
              "127.0.0.1:" + receiverSocket.getLocalPort());
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.handshake();
      final byte[] request = new byte[] {1, 0, 11};
      sink.sendEvent(request);
      sink.sendEvent(request);

      receiverSocket.setSoTimeout(1000);
      for (final short type :
          new short[] {
            PipeRequestType.HANDSHAKE_DATANODE_V2.getType(),
            PipeRequestType.HANDSHAKE_DATANODE_V2.getType(),
            11,
            PipeRequestType.HANDSHAKE_DATANODE_V2.getType(),
            11
          }) {
        final byte[] buffer = new byte[65_507];
        final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        receiverSocket.receive(packet);
        Assert.assertEquals(type, decodeAirGapDatagram(buffer, packet.getLength()).type);
        Assert.assertTrue(ByteBuffer.wrap(buffer).getLong() < 0);
      }
    }
  }

  @Test
  public void testStrictUnidirectionalDoesNotRefreshSessionForEmptyHeartbeat() throws Exception {
    try (final DatagramSocket receiverSocket = new DatagramSocket(0);
        final UdpTestingIoTDBDataRegionAirGapSink sink =
            new UdpTestingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
      parameters
          .getAttribute()
          .put(PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, "true");
      parameters.getAttribute().put(PipeSinkConstant.SINK_AIR_GAP_UDP_REQUEST_COPY_COUNT_KEY, "1");
      parameters
          .getAttribute()
          .put(
              PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY,
              "127.0.0.1:" + receiverSocket.getLocalPort());
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.handshake();

      receiverSocket.setSoTimeout(1000);
      final byte[] buffer = new byte[65_507];
      final DatagramPacket handshakePacket = new DatagramPacket(buffer, buffer.length);
      receiverSocket.receive(handshakePacket);
      Assert.assertEquals(
          PipeRequestType.HANDSHAKE_DATANODE_V2.getType(),
          decodeAirGapDatagram(buffer, handshakePacket.getLength()).type);

      sink.transfer(new PipeHeartbeatEvent(-1, false));

      receiverSocket.setSoTimeout(200);
      Assert.assertThrows(
          SocketTimeoutException.class,
          () -> receiverSocket.receive(new DatagramPacket(new byte[65_507], 65_507)));
    }
  }

  @Test
  public void testUdpDefaultAndExplicitFalseRequireAcknowledgement() throws Exception {
    for (final String strictValue : Arrays.asList(null, "false")) {
      try (final DatagramSocket receiverSocket = new DatagramSocket(0);
          final UdpTestingIoTDBDataRegionAirGapSink sink =
              new UdpTestingIoTDBDataRegionAirGapSink()) {
        final PipeParameters parameters = buildParameters(false);
        parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
        if (strictValue != null) {
          parameters
              .getAttribute()
              .put(PipeSinkConstant.SINK_AIR_GAP_STRICT_UNIDIRECTIONAL_KEY, strictValue);
        }
        sink.validate(new PipeParameterValidator(parameters));
        sink.customize(
            parameters,
            new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
        final byte[] request = new byte[2500];
        request[0] = 1;
        request[2] = (byte) PipeRequestType.TRANSFER_TABLET_RAW.getType();
        Assert.assertThrows(
            SocketTimeoutException.class,
            () -> sink.sendUdp(receiverSocket.getLocalPort(), request));
        receiverSocket.setSoTimeout(1000);
        final byte[] buffer = new byte[3000];
        final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        receiverSocket.receive(packet);
        Assert.assertEquals(request.length + 3 * Long.BYTES, packet.getLength());
        Assert.assertEquals(
            PipeRequestType.TRANSFER_TABLET_RAW.getType(),
            decodeAirGapDatagram(buffer, packet.getLength()).type);
      }
    }
  }

  @Test
  public void testCompletionBarrierRetriesUnacknowledgedBatch() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_SIZE_KEY, "1");
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      final PipeRawTabletInsertionEvent tablet = createPipeRawTabletInsertionEvent(null, 1L, 1L);
      sink.failNextSend = true;
      Assert.assertThrows(PipeConnectionException.class, () -> sink.transfer(tablet));
      Assert.assertFalse(tablet.isReleased());
      Assert.assertEquals(1, sink.getBatchSize());

      sink.transfer(new PipeHeartbeatEvent(1, false, true));
      Assert.assertEquals(0, sink.getBatchSize());
      Assert.assertTrue(tablet.isReleased());
      Assert.assertEquals(2, sink.sentRequests.size());
      Assert.assertArrayEquals(sink.sentRequests.get(0), sink.sentRequests.get(1));
    }
  }

  @Test
  public void testTransferTabletBatchOverAirGap() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 1L));
      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 2L));

      Thread.sleep(300L);
      sink.transfer(new PipeHeartbeatEvent(-1, false));

      Assert.assertEquals(1, sink.sentRequests.size());

      final TPipeTransferReq req = toTPipeTransferReq(sink.sentRequests.get(0));
      Assert.assertEquals(PipeRequestType.TRANSFER_TABLET_BATCH_V2.getType(), req.type);

      final PipeTransferTabletBatchReqV2 batchReq =
          PipeTransferTabletBatchReqV2.fromTPipeTransferReq(req);
      Assert.assertEquals(2, batchReq.getTabletReqs().size());
    }
  }

  @Test
  public void testTransferTsFileBatchOverAirGap() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(true);
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 1L));
      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 2L));

      Thread.sleep(300L);
      sink.transfer(new PipeHeartbeatEvent(-1, false));

      Assert.assertEquals(0, sink.getBatchSize());
      sink.transfer(new PipeHeartbeatEvent(-1, false));

      final List<Short> requestTypes = new ArrayList<>();
      long transferredTsFileBytes = 0;
      for (final byte[] requestBytes : sink.sentRequests) {
        final TPipeTransferReq req = toTPipeTransferReq(requestBytes);
        requestTypes.add(req.type);
        if (req.type == PipeRequestType.TRANSFER_TS_FILE_PIECE.getType()) {
          transferredTsFileBytes +=
              PipeTransferTsFilePieceReq.fromTPipeTransferReq(req).getFilePiece().length;
        }
      }

      Assert.assertTrue(requestTypes.contains(PipeRequestType.TRANSFER_TS_FILE_PIECE.getType()));
      Assert.assertTrue(
          requestTypes.contains(PipeRequestType.TRANSFER_TS_FILE_SEAL_WITH_MOD.getType()));
      Assert.assertFalse(requestTypes.contains(PipeRequestType.TRANSFER_TABLET_RAW_V2.getType()));
      Assert.assertFalse(requestTypes.contains(PipeRequestType.TRANSFER_TABLET_BATCH_V2.getType()));
      Assert.assertEquals(transferredTsFileBytes, sink.rateLimitedBytes.get());
    }
  }

  @Test
  public void testUdpAirGapSlicing() throws Exception {
    try (final DatagramSocket receiverSocket = new DatagramSocket(0);
        final UdpTestingIoTDBDataRegionAirGapSink sink =
            new UdpTestingIoTDBDataRegionAirGapSink()) {
      final Map<String, String> attributes = buildParameterAttributes(false);
      attributes.put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
      attributes.put(PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, "1024");

      final PipeParameters parameters = new PipeParameters(attributes);
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));

      final List<TPipeTransferReq> receivedRequests = new ArrayList<>();
      final List<Integer> receivedPacketSizes = new ArrayList<>();
      final AtomicBoolean senderFinished = new AtomicBoolean(false);
      final AtomicReference<Throwable> receiverException = new AtomicReference<>();
      final Thread receiverThread =
          new Thread(
              () -> {
                try {
                  receiverSocket.setSoTimeout(100);
                  while (!senderFinished.get()) {
                    final byte[] buffer = new byte[2048];
                    final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                    try {
                      receiverSocket.receive(packet);
                      receivedPacketSizes.add(packet.getLength());
                      receivedRequests.add(decodeAirGapDatagram(buffer, packet.getLength()));
                      final ByteBuffer responseBuffer =
                          ByteBuffer.allocate(Long.BYTES + AirGapOneByteResponse.OK.length)
                              .putLong(ByteBuffer.wrap(buffer, 0, Long.BYTES).getLong())
                              .put(AirGapOneByteResponse.OK);
                      receiverSocket.send(
                          new DatagramPacket(
                              responseBuffer.array(),
                              responseBuffer.array().length,
                              packet.getAddress(),
                              packet.getPort()));
                    } catch (final SocketTimeoutException ignored) {
                      // Poll until the sender has finished all datagrams.
                    }
                  }
                } catch (final Throwable ignored) {
                  receiverException.set(ignored);
                }
              });
      receiverThread.start();

      final byte[] request = new byte[2500];
      request[0] = 1;
      final byte[] type = org.apache.tsfile.utils.BytesUtils.shortToBytes((short) 11);
      request[1] = type[0];
      request[2] = type[1];

      try {
        Assert.assertTrue(sink.sendUdp(receiverSocket.getLocalPort(), request));
      } finally {
        senderFinished.set(true);
      }

      receiverThread.join(30_000);
      Assert.assertFalse(receiverThread.isAlive());
      Assert.assertNull(receiverException.get());
      Assert.assertTrue(receivedRequests.size() > 1);
      for (final int packetSize : receivedPacketSizes) {
        Assert.assertTrue(packetSize <= 1024);
      }
      for (final TPipeTransferReq receivedRequest : receivedRequests) {
        Assert.assertEquals(PipeRequestType.TRANSFER_SLICE.getType(), receivedRequest.type);
        Assert.assertTrue(receivedRequest.body.remaining() < 1024);
      }
    }
  }

  @Test
  public void testUdpAirGapRejectsOversizedAcknowledgement() throws Exception {
    try (final DatagramSocket receiverSocket = new DatagramSocket(0);
        final UdpTestingIoTDBDataRegionAirGapSink sink =
            new UdpTestingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = new PipeParameters(buildParameterAttributes(false));
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));

      final AtomicBoolean oversizedAcknowledgementSent = new AtomicBoolean(false);
      final AtomicReference<Throwable> receiverException = new AtomicReference<>();
      final Thread receiverThread =
          new Thread(
              () -> {
                try {
                  final byte[] buffer = new byte[2048];
                  final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                  receiverSocket.receive(packet);
                  final long requestId = ByteBuffer.wrap(buffer, 0, Long.BYTES).getLong();
                  final byte[] oversizedAck =
                      ByteBuffer.allocate(Long.BYTES + AirGapOneByteResponse.OK.length + 1)
                          .putLong(requestId)
                          .put(AirGapOneByteResponse.OK)
                          .put((byte) 1)
                          .array();
                  receiverSocket.send(
                      new DatagramPacket(
                          oversizedAck,
                          oversizedAck.length,
                          packet.getAddress(),
                          packet.getPort()));
                  oversizedAcknowledgementSent.set(true);
                } catch (final Throwable t) {
                  receiverException.set(t);
                }
              });
      receiverThread.start();

      try {
        Assert.assertThrows(
            SocketTimeoutException.class,
            () -> sink.sendUdp(receiverSocket.getLocalPort(), new byte[] {1, 0, 1}));
      } finally {
        receiverSocket.close();
      }

      receiverThread.join(30_000);
      Assert.assertFalse(receiverThread.isAlive());
      Assert.assertNull(receiverException.get());
      Assert.assertTrue(oversizedAcknowledgementSent.get());
    }
  }

  @Test
  public void testUdpAirGapIgnoresStaleAcknowledgement() throws Exception {
    try (final DatagramSocket receiverSocket = new DatagramSocket(0);
        final UdpTestingIoTDBDataRegionAirGapSink sink =
            new UdpTestingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = new PipeParameters(buildParameterAttributes(false));
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_TRANSPORT_KEY, "udp");
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_AIR_GAP_UDP_PACKET_SIZE_KEY, "1024");
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));

      final AtomicBoolean secondPacketReceived = new AtomicBoolean(false);
      final AtomicReference<Throwable> receiverException = new AtomicReference<>();
      final Thread receiverThread =
          new Thread(
              () -> {
                try {
                  final byte[] buffer = new byte[2048];
                  final DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                  receiverSocket.receive(packet);
                  final long requestId = ByteBuffer.wrap(buffer, 0, Long.BYTES).getLong();
                  sendUdpAck(receiverSocket, packet, requestId);
                  receiverSocket.receive(packet);
                  sendUdpAck(receiverSocket, packet, requestId);
                  secondPacketReceived.set(true);
                } catch (final Throwable t) {
                  receiverException.set(t);
                }
              });
      receiverThread.start();

      try {
        final byte[] request = new byte[2500];
        request[0] = 1;
        request[1] = 0;
        request[2] = 1;
        Assert.assertThrows(
            SocketTimeoutException.class,
            () -> sink.sendUdp(receiverSocket.getLocalPort(), request));
      } finally {
        receiverSocket.close();
      }

      receiverThread.join(30_000);
      Assert.assertFalse(receiverThread.isAlive());
      Assert.assertNull(receiverException.get());
      Assert.assertTrue(secondPacketReceived.get());
    }
  }

  private PipeParameters buildParameters(final boolean useTsFileBatch) {
    return new PipeParameters(buildParameterAttributes(useTsFileBatch));
  }

  private Map<String, String> buildParameterAttributes(final boolean useTsFileBatch) {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY,
        BuiltinPipePlugin.IOTDB_AIR_GAP_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY, "127.0.0.1:6668");
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_DELAY_MS_KEY, "200");
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_SIZE_KEY, "1048576");
    if (useTsFileBatch) {
      attributes.put(PipeSinkConstant.CONNECTOR_FORMAT_KEY, "tsfile");
    }
    return attributes;
  }

  private PipeRawTabletInsertionEvent createPipeRawTabletInsertionEvent(
      final String pipeName, final long creationTime, final long value) {
    final List<IMeasurementSchema> schemaList =
        Arrays.asList(new MeasurementSchema("s1", TSDataType.INT64));
    final Tablet tablet = new Tablet("root.db.d1", schemaList, 1);
    tablet.addTimestamp(0, value);
    tablet.addValue("s1", 0, value);
    return new PipeRawTabletInsertionEvent(
        false,
        "root.db",
        "db",
        "root.db",
        tablet,
        false,
        pipeName,
        creationTime,
        null,
        null,
        false);
  }

  private static TPipeTransferReq toTPipeTransferReq(final byte[] requestBytes) {
    final ByteBuffer buffer = ByteBuffer.wrap(requestBytes);

    final TPipeTransferReq req = new TPipeTransferReq();
    req.version = ReadWriteIOUtils.readByte(buffer);
    req.type = ReadWriteIOUtils.readShort(buffer);
    req.body = buffer.slice();
    return req;
  }

  private static TPipeTransferReq decodeAirGapDatagram(final byte[] datagram, final int length) {
    final ByteBuffer buffer = ByteBuffer.wrap(datagram, Long.BYTES, length - Long.BYTES);
    final int payloadLength = ReadWriteIOUtils.readInt(buffer);
    Assert.assertEquals(payloadLength, ReadWriteIOUtils.readInt(buffer));
    Assert.assertEquals(length - Long.BYTES - 2 * Integer.BYTES, payloadLength);

    final long expectedChecksum = ReadWriteIOUtils.readLong(buffer);
    final byte[] payload = new byte[payloadLength - Long.BYTES];
    buffer.get(payload);

    final CRC32 crc32 = new CRC32();
    crc32.update(payload, 0, payload.length);
    Assert.assertEquals(expectedChecksum, crc32.getValue());
    return toTPipeTransferReq(payload);
  }

  private static void sendUdpAck(
      final DatagramSocket socket, final DatagramPacket requestPacket, final long requestId)
      throws IOException {
    final byte[] ack =
        ByteBuffer.allocate(Long.BYTES + AirGapOneByteResponse.OK.length)
            .putLong(requestId)
            .put(AirGapOneByteResponse.OK)
            .array();
    socket.send(
        new DatagramPacket(ack, ack.length, requestPacket.getAddress(), requestPacket.getPort()));
  }

  private static class RecordingIoTDBDataRegionAirGapSink extends IoTDBDataRegionAirGapSink {

    private final List<byte[]> sentRequests = new ArrayList<>();
    private final AtomicLong rateLimitedBytes = new AtomicLong(0);
    private boolean failNextSend;

    private void prepareSocket() {
      sockets.set(0, new TestingAirGapSocket());
      isSocketAlive.set(0, true);
    }

    @Override
    protected int nextSocketIndex() {
      return 0;
    }

    @Override
    protected boolean sendBytesWithRateLimitCheck(
        final AirGapSocket socket, final byte[] bytes, final LongPredicate rateLimit)
        throws IOException {
      if (!rateLimit.test(bytes.length)) {
        return true;
      }
      sentRequests.add(Arrays.copyOf(bytes, bytes.length));
      if (failNextSend) {
        failNextSend = false;
        throw new IOException("Receiver ACK was lost");
      }
      return true;
    }

    @Override
    protected void mayLimitRateAndRecordIO(final long requiredBytes) {
      rateLimitedBytes.addAndGet(requiredBytes);
    }

    @Override
    boolean mayLimitRateAndRecordIO(final long requiredBytes, final BooleanSupplier canContinue) {
      rateLimitedBytes.addAndGet(requiredBytes);
      return canContinue.getAsBoolean();
    }

    private static class TestingAirGapSocket extends AirGapSocket {

      private TestingAirGapSocket() {
        super("127.0.0.1", 6668);
      }

      @Override
      public synchronized void setSoTimeout(final int timeout) {
        // No-op for unit test.
      }
    }
  }

  private static class UdpTestingIoTDBDataRegionAirGapSink extends IoTDBDataRegionAirGapSink {

    private void sendEvent(final byte[] request) throws IOException {
      Assert.assertTrue(sendBytes(sockets.get(nextSocketIndex()), request));
    }

    private boolean sendUdp(final int port, final byte[] request) throws Exception {
      final AirGapSocket socket = new AirGapSocket("127.0.0.1", port);
      try (final Socket ignored = socket) {
        socket.connectUdp(1000);
        return sendBytes(socket, request);
      }
    }
  }
}
