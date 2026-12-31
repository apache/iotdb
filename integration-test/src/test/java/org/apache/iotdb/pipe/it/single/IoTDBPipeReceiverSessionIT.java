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

package org.apache.iotdb.pipe.it.single;

import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressor;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressorFactory;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.IoTDBSinkRequestVersion;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV1Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV2Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigSnapshotPieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV1Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV2Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReq;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;
import org.apache.iotdb.service.rpc.thrift.TSCloseSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.net.Socket;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class})
public class IoTDBPipeReceiverSessionIT {

  private static final String DATA_NODE_DEVICE = "root.pipe_receiver_session.d1";
  private static final String COMPRESSED_DEVICE = "root.pipe_receiver_compressed_auth.d1";

  @BeforeClass
  public static void setUp() {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setPipeAirGapReceiverEnabled(true)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testDataNodeReceiverSessionHandling() throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client = createClient(dataNode)) {
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client.pipeTransfer(buildTabletReq(1, 1)).getStatus().getCode());
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client.getBackupConfiguration().getStatus().getCode());
      Assert.assertTrue(client.fetchAllConnectionsInfo().getConnectionInfoList().isEmpty());
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client
              .pipeSubscribe(new TPipeSubscribeReq().setVersion((byte) 1).setType((short) 0))
              .getStatus()
              .getCode());

      Assert.assertEquals(
          TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
                      CommonDescriptor.getInstance().getConfig().getTimestampPrecision()))
              .getStatus()
              .getCode());
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(
                      buildHandshakeParams(null, null)))
              .getStatus()
              .getCode());

      final TPipeTransferResp wrongPasswordResp =
          client.pipeTransfer(
              PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(
                  buildHandshakeParams(SessionConfig.DEFAULT_USER, "wrong-password")));
      Assert.assertNotEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), wrongPasswordResp.getStatus().getCode());
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client.pipeTransfer(buildTabletReq(1, 1)).getStatus().getCode());

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(
                      buildHandshakeParams(
                          SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD)))
              .getStatus()
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.pipeTransfer(buildTabletReq(1, 1)).getStatus().getCode());
    }

    try (final IoTDBSyncClient client = createClient(dataNode)) {
      final TSOpenSessionResp openSessionResp = client.openSession(createOpenSessionReq());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), openSessionResp.getStatus().getCode());
      try {
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            client.getBackupConfiguration().getStatus().getCode());
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            client.pipeTransfer(buildTabletReq(2, 2)).getStatus().getCode());
      } finally {
        client.closeSession(new TSCloseSessionReq(openSessionResp.getSessionId()));
      }
    }

    assertRowCount(DATA_NODE_DEVICE, 2);
  }

  @Test
  public void testConfigNodeReceiverSessionHandling() throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client = createClient(dataNode)) {
      Assert.assertEquals(
          TSStatusCode.PIPE_CONFIG_RECEIVER_HANDSHAKE_NEEDED.getStatusCode(),
          client.pipeTransfer(buildEmptyConfigPlanReq()).getStatus().getCode());
      Assert.assertEquals(
          TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferConfigNodeHandshakeV1Req.toTPipeTransferReq(
                      CommonDescriptor.getInstance().getConfig().getTimestampPrecision()))
              .getStatus()
              .getCode());
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(
                      buildHandshakeParams(null, null)))
              .getStatus()
              .getCode());

      final TPipeTransferResp wrongPasswordResp =
          client.pipeTransfer(
              PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(
                  buildHandshakeParams(SessionConfig.DEFAULT_USER, "wrong-password")));
      Assert.assertNotEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), wrongPasswordResp.getStatus().getCode());
      Assert.assertEquals(
          TSStatusCode.PIPE_CONFIG_RECEIVER_HANDSHAKE_NEEDED.getStatusCode(),
          client.pipeTransfer(buildEmptyConfigPlanReq()).getStatus().getCode());

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .pipeTransfer(
                  PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(
                      buildHandshakeParams(
                          SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD)))
              .getStatus()
              .getCode());
      Assert.assertNotEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          client.pipeTransfer(buildEmptyConfigPlanReq()).getStatus().getCode());
    }
  }

  @Test
  public void testUnauthenticatedCompressedSliceWrappingCompressedAirGapTransferIsRejected()
      throws Exception {
    final TPipeTransferReq handshakeRequest =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq nestedCompressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshakeRequest, Collections.emptyList());
    final ByteBuffer nestedCompressedBody = nestedCompressedRequest.body.duplicate();
    final int midpoint = nestedCompressedBody.limit() / 2;
    final TPipeTransferReq sliceRequest =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, nestedCompressedRequest.getType(), 0, 2, nestedCompressedBody, 0, midpoint);
    final TPipeTransferReq compressedSliceRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(sliceRequest, Collections.emptyList());

    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    final byte[] requestBytes = serializePipeTransferRequest(compressedSliceRequest);
    final CRC32 crc32 = new CRC32();
    crc32.update(requestBytes);
    final int payloadLength = Long.BYTES + requestBytes.length;
    final ByteBuffer airGapFrame =
        ByteBuffer.allocate(2 * Integer.BYTES + payloadLength)
            .putInt(payloadLength)
            .putInt(payloadLength)
            .putLong(crc32.getValue())
            .put(requestBytes);

    try (final Socket socket = new Socket(dataNode.getIp(), dataNode.getPipeAirGapReceiverPort())) {
      socket.setSoTimeout(5_000);
      socket.getOutputStream().write(airGapFrame.array());
      Assert.assertEquals(
          Byte.toUnsignedInt(AirGapOneByteResponse.FAIL[0]), socket.getInputStream().read());
    }
  }

  @Test
  public void testAuthenticatedCompressedPipeTransferStillWorks() throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client = createClient(dataNode)) {
      final TSOpenSessionResp openSessionResp = client.openSession(createOpenSessionReq());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), openSessionResp.getStatus().getCode());
      try {
        final TPipeTransferResp handshakeResponse =
            client.pipeTransfer(
                PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(
                    buildHandshakeParams(
                        SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD)));
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(), handshakeResponse.getStatus().getCode());

        final TPipeTransferResp response =
            client.pipeTransfer(
                PipeTransferCompressedReq.toTPipeTransferReq(
                    buildTabletReq(COMPRESSED_DEVICE, 1, 1), Collections.emptyList()));
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
      } finally {
        client.closeSession(new TSCloseSessionReq(openSessionResp.getSessionId()));
      }
    }

    assertRowCount(COMPRESSED_DEVICE, 1);
  }

  @Test
  public void testCompressedConfigSnapshotPieceAfterConfigNodeHandshake() throws Exception {
    final int preAuthLimit =
        CommonDescriptor.getInstance()
            .getConfig()
            .getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes();
    final TPipeTransferReq handshakeRequest =
        buildConfigNodeHandshakeReq(SessionConfig.DEFAULT_PASSWORD);
    final TPipeTransferReq compressedSnapshotPiece =
        buildCompressedConfigSnapshotPiece(preAuthLimit + 1);
    Assert.assertTrue(
        PipeTransferCompressedReq.getMaxDecompressedLengthInBytes(compressedSnapshotPiece)
            > preAuthLimit);

    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client = createClient(dataNode)) {
      final TPipeTransferResp handshakeResponse = client.pipeTransfer(handshakeRequest);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), handshakeResponse.getStatus().getCode());

      final TPipeTransferResp response = client.pipeTransfer(compressedSnapshotPiece);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());

      final TPipeTransferResp failedHandshakeResponse =
          client.pipeTransfer(buildConfigNodeHandshakeReq("incorrect-password"));
      Assert.assertEquals(
          TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode(),
          failedHandshakeResponse.getStatus().getCode());

      final TPipeTransferReq malformedCompressedRequest =
          new TPipeTransferReq()
              .setVersion((byte) 1)
              .setType(PipeRequestType.TRANSFER_COMPRESSED.getType())
              .setBody(new byte[0]);
      final TPipeTransferResp responseAfterFailedHandshake =
          client.pipeTransfer(malformedCompressedRequest);
      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(),
          responseAfterFailedHandshake.getStatus().getCode());
    }

    try (final Socket socket = new Socket(dataNode.getIp(), dataNode.getPipeAirGapReceiverPort())) {
      socket.setSoTimeout(5_000);
      assertAirGapPipeTransferSucceeded(
          socket, buildConfigNodeHandshakeReq(SessionConfig.DEFAULT_PASSWORD));
      assertAirGapPipeTransferSucceeded(
          socket, buildCompressedConfigSnapshotPiece(preAuthLimit + 1));
    }
  }

  private static TPipeTransferReq buildConfigNodeHandshakeReq(final String password)
      throws Exception {
    final Map<String, String> params = new HashMap<>();
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, "pipe-session-config-it");
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, SessionConfig.DEFAULT_USER);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, password);
    return PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(params);
  }

  private static TPipeTransferReq buildCompressedConfigSnapshotPiece(final int pieceSize)
      throws Exception {
    final byte[] snapshotPiece = new byte[pieceSize];
    final TPipeTransferReq configSnapshotPiece =
        PipeTransferConfigSnapshotPieceReq.toTPipeTransferReq(
            "compressed-config-" + UUID.randomUUID() + ".snapshot", 0L, snapshotPiece);
    return PipeTransferCompressedReq.toTPipeTransferReq(
        configSnapshotPiece,
        Collections.singletonList(
            PipeCompressorFactory.getCompressor(
                PipeCompressor.PipeCompressionType.GZIP.getIndex())));
  }

  private static byte[] serializePipeTransferRequest(final TPipeTransferReq request) {
    final ByteBuffer body = request.bufferForBody();
    return ByteBuffer.allocate(Byte.BYTES + Short.BYTES + body.remaining())
        .put(request.getVersion())
        .putShort(request.getType())
        .put(body.duplicate())
        .array();
  }

  private static void assertAirGapPipeTransferSucceeded(
      final Socket socket, final TPipeTransferReq request) throws Exception {
    final byte[] requestBytes = serializePipeTransferRequest(request);
    final CRC32 crc32 = new CRC32();
    crc32.update(requestBytes);
    final int payloadLength = Long.BYTES + requestBytes.length;
    final ByteBuffer airGapFrame =
        ByteBuffer.allocate(2 * Integer.BYTES + payloadLength)
            .putInt(payloadLength)
            .putInt(payloadLength)
            .putLong(crc32.getValue())
            .put(requestBytes);

    socket.getOutputStream().write(airGapFrame.array());
    Assert.assertEquals(
        Byte.toUnsignedInt(AirGapOneByteResponse.OK[0]), socket.getInputStream().read());
  }

  private TPipeTransferReq buildEmptyConfigPlanReq() {
    return new TPipeTransferReq()
        .setVersion(IoTDBSinkRequestVersion.VERSION_1.getVersion())
        .setType(PipeRequestType.TRANSFER_CONFIG_PLAN.getType())
        .setBody(ByteBuffer.allocate(0));
  }

  private TPipeTransferReq buildTabletReq(final long timestamp, final int value) throws Exception {
    return buildTabletReq(DATA_NODE_DEVICE, timestamp, value);
  }

  private TPipeTransferReq buildTabletReq(
      final String device, final long timestamp, final int value) throws Exception {
    final Tablet tablet =
        new Tablet(
            device, Collections.singletonList(new MeasurementSchema("s1", TSDataType.INT32)), 1);
    final int rowIndex = tablet.rowSize++;
    tablet.addTimestamp(rowIndex, timestamp);
    tablet.addValue("s1", rowIndex, value);
    return PipeTransferTabletRawReq.toTPipeTransferReq(tablet, false);
  }

  private Map<String, String> buildHandshakeParams(final String username, final String password) {
    final Map<String, String> params = new HashMap<>();
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID,
        "pipe-session-it-" + UUID.randomUUID());
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    if (username != null) {
      params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, username);
    }
    if (password != null) {
      params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, password);
    }
    return params;
  }

  private IoTDBSyncClient createClient(final DataNodeWrapper dataNode) throws Exception {
    return new IoTDBSyncClient(
        new ThriftClientProperty.Builder().build(),
        dataNode.getIp(),
        dataNode.getPort(),
        false,
        null,
        null);
  }

  private TSOpenSessionReq createOpenSessionReq() {
    final TSOpenSessionReq req = new TSOpenSessionReq();
    req.setClient_protocol(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
    req.setUsername(SessionConfig.DEFAULT_USER);
    req.setPassword(SessionConfig.DEFAULT_PASSWORD);
    req.setZoneId(ZoneId.systemDefault().toString());
    req.putToConfiguration("version", IoTDBConstant.ClientVersion.V_1_0.toString());
    req.putToConfiguration("sql_dialect", "tree");
    return req;
  }

  private void assertRowCount(final String device, final int expectedCount) throws Exception {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SELECT COUNT(s1) FROM " + device)) {
      Assert.assertTrue(resultSet.next());
      Assert.assertEquals(expectedCount, resultSet.getInt(1));
    }
  }
}
