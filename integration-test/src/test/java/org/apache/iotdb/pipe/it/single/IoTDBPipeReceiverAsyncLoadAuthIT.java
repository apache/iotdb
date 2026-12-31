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

import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressor;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressorFactory;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferPipeReceiverRuntimeInfoCleanupReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.commons.utils.JVMCommonUtils;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeDeleteTimeSeriesPlan;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV2Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigPlanReq;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigSnapshotPieceReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowVariablesResp;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV1Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV2Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.it.utils.TsFileGenerator;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;
import org.apache.iotdb.service.rpc.thrift.TSCloseSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

import static org.apache.iotdb.db.it.utils.TestUtils.createUser;
import static org.apache.iotdb.db.it.utils.TestUtils.grantUserSeriesPrivilege;

/**
 * Verifies that the thrift pipe receiver loads asynchronously TsFiles with the privileges of the
 * authenticated sender. The asynchronous load is executed by the active loader in another thread,
 * so the receiver must hand the sender's identity over to it explicitly.
 */
@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class})
public class IoTDBPipeReceiverAsyncLoadAuthIT {

  private static final String DATABASE = "root.pipe_receiver_async_auth";
  private static final String DEVICE = DATABASE + ".d1";
  private static final String NO_WRITE_MEASUREMENT = "no_write";
  private static final String WRITE_MEASUREMENT = "write";
  private static final String LOCALLY_DROPPED_MEASUREMENT = "dropped_by_operator";
  private static final String LOCALLY_DROPPED_WITH_OPTIONS_MEASUREMENT = "dropped_with_options";
  private static final String LOW_SPACE_RETRY_MEASUREMENT = "low_space_retry";
  private static final IMeasurementSchema NO_WRITE_SCHEMA =
      new MeasurementSchema(NO_WRITE_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE);
  private static final IMeasurementSchema WRITE_SCHEMA =
      new MeasurementSchema(WRITE_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE);
  private static final IMeasurementSchema LOCALLY_DROPPED_SCHEMA =
      new MeasurementSchema(LOCALLY_DROPPED_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE);
  private static final IMeasurementSchema LOCALLY_DROPPED_WITH_OPTIONS_SCHEMA =
      new MeasurementSchema(
          LOCALLY_DROPPED_WITH_OPTIONS_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE);
  private static final IMeasurementSchema LOW_SPACE_RETRY_SCHEMA =
      new MeasurementSchema(LOW_SPACE_RETRY_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE);

  private static final String NO_WRITE_USER = "pipe_receiver_no_write_user";
  private static final String WRITE_USER = "pipe_receiver_write_user";
  private static final String MULTIPATH_USER = "pipe_receiver_multipath_user";
  private static final String PASSWORD = "StrngPsWd@623451";
  private static final String SENDER_CLUSTER_ID = "IT_PIPE_RECEIVER_SENDER_CLUSTER";
  private static final long TIME_PARTITION_INTERVAL = 10 * 1000L;
  private static final int POINT_COUNT = 10;
  private static final double PIPE_ASYNC_LOAD_DISK_SPACE_SAFETY_MARGIN = 0.05;
  private static final double TEST_DISK_SPACE_HEADROOM_RATIO = 0.005;

  private static File tmpDir;

  @BeforeClass
  public static void setUp() throws Exception {
    tmpDir = new File(Files.createTempDirectory("pipe-receiver-async-auth").toUri());
    // Match the configuration of the other pipe integration tests: the receiver refuses handshakes
    // when the DataNode cannot reserve pipe memory.
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(true)
        .setPipeAirGapReceiverEnabled(true)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false)
        .setEnforceStrongPassword(false)
        .setTimePartitionInterval(TIME_PARTITION_INTERVAL);
    EnvFactory.getEnv()
        .getConfig()
        .getDataNodeConfig()
        .setLoadActiveListeningCheckIntervalSeconds(1);
    EnvFactory.getEnv().initClusterEnvironment();
    prepareSchema();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
    FileUtils.deleteDirectory(tmpDir);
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

  private static byte[] serializePipeTransferRequest(final TPipeTransferReq request) {
    final ByteBuffer body = request.bufferForBody();
    return ByteBuffer.allocate(Byte.BYTES + Short.BYTES + body.remaining())
        .put(request.getVersion())
        .putShort(request.getType())
        .put(body.duplicate())
        .array();
  }

  @Test
  public void testAuthenticatedCompressedPipeTransferStillWorks() throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TSOpenSessionResp openSessionResp =
          client.openSession(
              buildOpenSessionReq(SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), openSessionResp.getStatus().getCode());
      try {
        final TPipeTransferResp handshakeResponse =
            client.pipeTransfer(
                buildHandshakeReq(
                    SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, false));
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(), handshakeResponse.getStatus().getCode());

        final TPipeTransferReq cleanupRequest =
            PipeTransferPipeReceiverRuntimeInfoCleanupReq.toTPipeTransferReq(
                "compressed-auth-" + UUID.randomUUID(), 1L);
        final TPipeTransferResp response =
            client.pipeTransfer(
                PipeTransferCompressedReq.toTPipeTransferReq(
                    cleanupRequest, Collections.emptyList()));
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
      } finally {
        client.closeSession(new TSCloseSessionReq(openSessionResp.getSessionId()));
      }
    }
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
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TPipeTransferResp handshakeResponse = client.pipeTransfer(handshakeRequest);
      Assert.assertEquals(
          "ConfigNode handshake through the DataNode receiver failed: "
              + handshakeResponse.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          handshakeResponse.getStatus().getCode());

      final TPipeTransferResp response = client.pipeTransfer(compressedSnapshotPiece);
      Assert.assertEquals(
          "Compressed ConfigNode snapshot piece through the DataNode receiver failed: "
              + response.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          response.getStatus().getCode());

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
          "A failed ConfigNode handshake must clear compressed-request admission state",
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

  @Test
  public void testConfigPlanRequiresPrivilegesOnEveryTreePath() throws Exception {
    createUser(MULTIPATH_USER, PASSWORD);

    final String authorizedControlPath = DEVICE + ".pipe_multipath_control";
    final String authorizedPath = DEVICE + ".pipe_multipath_authorized";
    final String unauthorizedPath = DEVICE + ".pipe_multipath_unauthorized";
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      for (final String path :
          new String[] {authorizedControlPath, authorizedPath, unauthorizedPath}) {
        statement.execute("create timeseries " + path + " INT32");
      }
    }
    grantUserSeriesPrivilege(MULTIPATH_USER, PrivilegeType.WRITE_SCHEMA, authorizedControlPath);
    grantUserSeriesPrivilege(MULTIPATH_USER, PrivilegeType.WRITE_SCHEMA, authorizedPath);

    final PathPatternTree authorizedControlTree = new PathPatternTree();
    authorizedControlTree.appendPathPattern(new PartialPath(authorizedControlPath));
    final TPipeTransferResp authorizedResponse =
        sendConfigPlan(
            new PipeDeleteTimeSeriesPlan(authorizedControlTree.serialize()), MULTIPATH_USER);
    Assert.assertEquals(
        "A config plan targeting an authorized path should be accepted: "
            + authorizedResponse.getStatus(),
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorizedResponse.getStatus().getCode());

    final PathPatternTree mixedPathTree = new PathPatternTree();
    mixedPathTree.appendPathPattern(new PartialPath(authorizedPath));
    mixedPathTree.appendPathPattern(new PartialPath(unauthorizedPath));
    final TPipeTransferResp mixedPathResponse =
        sendConfigPlan(new PipeDeleteTimeSeriesPlan(mixedPathTree.serialize()), MULTIPATH_USER);
    Assert.assertEquals(
        "A config plan must be rejected when any targeted path is unauthorized: "
            + mixedPathResponse.getStatus(),
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        mixedPathResponse.getStatus().getCode());
    assertTimeseriesExists(authorizedPath);
    assertTimeseriesExists(unauthorizedPath);
  }

  private static TPipeTransferReq buildConfigNodeHandshakeReq(final String password)
      throws IOException {
    return buildConfigNodeHandshakeReq(SessionConfig.DEFAULT_USER, password);
  }

  private static TPipeTransferReq buildConfigNodeHandshakeReq(
      final String user, final String password) throws IOException {
    final Map<String, String> params = new HashMap<>();
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, SENDER_CLUSTER_ID);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, user);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, password);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_NAME, "compressed_config_snapshot");
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_CREATION_TIME,
        Long.toString(System.currentTimeMillis()));
    return PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(params);
  }

  private static TPipeTransferResp sendConfigPlan(
      final PipeDeleteTimeSeriesPlan plan, final String user) throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TPipeTransferResp handshakeResponse =
          client.pipeTransfer(buildConfigNodeHandshakeReq(user, PASSWORD));
      Assert.assertEquals(
          "ConfigNode handshake failed: " + handshakeResponse.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          handshakeResponse.getStatus().getCode());
      return client.pipeTransfer(PipeTransferConfigPlanReq.toTPipeTransferReq(plan));
    }
  }

  private static void assertTimeseriesExists(final String path) throws Exception {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SHOW TIMESERIES " + path)) {
      Assert.assertTrue("Expected the timeseries to remain: " + path, resultSet.next());
    }
  }

  private static TPipeTransferReq buildCompressedConfigSnapshotPiece(final int pieceSize)
      throws IOException {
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

  private static void assertAirGapPipeTransferSucceeded(
      final Socket socket, final TPipeTransferReq request) throws IOException {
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

  @Test
  public void testAsyncLoadStrategyDoesNotElevatePipeSender() throws Exception {
    createUser(NO_WRITE_USER, PASSWORD);
    createUser(WRITE_USER, PASSWORD);
    grantUserSeriesPrivilege(WRITE_USER, PrivilegeType.WRITE_DATA, DATABASE + ".**");

    final File noWriteTsFile = new File(tmpDir, "1-0-0-0.tsfile");
    final File writeTsFile = new File(tmpDir, "2-0-0-0.tsfile");
    generateTsFile(noWriteTsFile, NO_WRITE_SCHEMA);
    generateTsFile(writeTsFile, WRITE_SCHEMA);

    // Control: the synchronous strategy loads with the privileges of the sender, so the account
    // without grants is rejected here.
    assertSealRejected(noWriteTsFile, NO_WRITE_USER, false);

    // The asynchronous strategy must not turn the same account into the super user.
    assertSealAccepted(noWriteTsFile, NO_WRITE_USER, true);

    // Positive control: the same asynchronous flow succeeds for an account holding WRITE_DATA.
    assertSealAccepted(writeTsFile, WRITE_USER, true);

    waitUntilActiveLoadIsIdle(TimeUnit.SECONDS.toMillis(60));
    assertCount(NO_WRITE_MEASUREMENT, 0);
    assertCount(WRITE_MEASUREMENT, POINT_COUNT);
  }

  @Test
  public void testAsyncLoadRetriesAfterTargetDiskSpaceIsRestored() throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    final File tsFile = new File(tmpDir, "low-space-retry.tsfile");
    generateTsFile(tsFile, LOW_SPACE_RETRY_SCHEMA);

    final File receiverBaseDir = new File(new File(dataNode.getSystemDir(), "pipe"), "receiver");
    final double minimumFreeRatio =
        Math.min(
            JVMCommonUtils.getDiskFreeRatio(getActiveLoadPendingDir(dataNode).getPath()),
            Math.min(
                JVMCommonUtils.getDiskFreeRatio(dataNode.getDataPath()),
                JVMCommonUtils.getDiskFreeRatio(receiverBaseDir.getPath())));
    final double lowSpaceWarningThreshold = minimumFreeRatio - TEST_DISK_SPACE_HEADROOM_RATIO;
    Assert.assertTrue(
        "The test disk must have enough free space to lower the warning threshold",
        lowSpaceWarningThreshold >= 0);
    Assert.assertTrue(
        "The target disk must be within the async-load safety margin",
        JVMCommonUtils.getDiskFreeRatio(getActiveLoadPendingDir(dataNode).getPath())
            <= lowSpaceWarningThreshold + PIPE_ASYNC_LOAD_DISK_SPACE_SAFETY_MARGIN);

    final double originalWarningThreshold;
    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection()) {
      final TShowVariablesResp variablesResponse = client.showVariables();
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), variablesResponse.getStatus().getCode());
      originalWarningThreshold =
          variablesResponse.getClusterParameters().getDiskSpaceWarningThreshold();
    }
    final int dataNodeId;

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      dataNodeId = getDataNodeId(statement);
      boolean restoreWarningThreshold = false;
      try {
        restoreWarningThreshold = true;
        setDataNodeConfiguration(statement, dataNodeId, Double.toString(lowSpaceWarningThreshold));

        try (final IoTDBSyncClient client =
            new IoTDBSyncClient(
                new ThriftClientProperty.Builder().build(),
                dataNode.getIp(),
                dataNode.getPort(),
                false,
                null,
                null)) {
          final TSOpenSessionResp openSessionResp =
              client.openSession(
                  buildOpenSessionReq(SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD));
          Assert.assertEquals(
              "Failed to open the default session: " + openSessionResp.getStatus(),
              TSStatusCode.SUCCESS_STATUS.getStatusCode(),
              openSessionResp.getStatus().getCode());

          try {
            final TPipeTransferResp handshakeResp =
                client.pipeTransfer(
                    buildHandshakeReq(
                        SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, true));
            Assert.assertEquals(
                "Handshake failed: " + handshakeResp.getStatus(),
                TSStatusCode.SUCCESS_STATUS.getStatusCode(),
                handshakeResp.getStatus().getCode());

            final TPipeTransferResp pieceResponse =
                client.pipeTransfer(
                    PipeTransferTsFilePieceReq.toTPipeTransferReq(
                        tsFile.getName(), 0L, Files.readAllBytes(tsFile.toPath())));
            Assert.assertEquals(
                TSStatusCode.SUCCESS_STATUS.getStatusCode(), pieceResponse.getStatus().getCode());
            Assert.assertEquals(
                tsFile.length(),
                PipeTransferFilePieceResp.fromTPipeTransferResp(pieceResponse)
                    .getEndWritingOffset());

            final TPipeTransferReq sealRequest =
                PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                        tsFile.getName(), tsFile.length(), DATABASE)
                    .setConversionTaskInfo(UUID.randomUUID().toString(), true);
            final TPipeTransferResp lowSpaceResponse = client.pipeTransfer(sealRequest);
            Assert.assertEquals(
                TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(),
                lowSpaceResponse.getStatus().getCode());
            Assert.assertTrue(StatusUtils.needRetryHelper(lowSpaceResponse.getStatus()));
            Assert.assertNotNull(
                "The receiver must retain the TsFile for retry",
                findFile(receiverBaseDir, tsFile.getName()));

            setDataNodeConfiguration(
                statement, dataNodeId, Double.toString(originalWarningThreshold));
            restoreWarningThreshold = false;

            final TPipeTransferResp resumePieceResponse =
                client.pipeTransfer(
                    PipeTransferTsFilePieceReq.toTPipeTransferReq(
                        tsFile.getName(), tsFile.length(), new byte[0]));
            Assert.assertEquals(
                TSStatusCode.SUCCESS_STATUS.getStatusCode(),
                resumePieceResponse.getStatus().getCode());
            Assert.assertEquals(
                tsFile.length(),
                PipeTransferFilePieceResp.fromTPipeTransferResp(resumePieceResponse)
                    .getEndWritingOffset());

            final TPipeTransferResp retrySealResponse = client.pipeTransfer(sealRequest);
            Assert.assertEquals(
                "The same TsFile should be accepted after disk space is restored: "
                    + retrySealResponse.getStatus(),
                TSStatusCode.SUCCESS_STATUS.getStatusCode(),
                retrySealResponse.getStatus().getCode());
          } finally {
            client.closeSession(new TSCloseSessionReq(openSessionResp.getSessionId()));
          }
        }
      } finally {
        if (restoreWarningThreshold) {
          setDataNodeConfiguration(
              statement, dataNodeId, Double.toString(originalWarningThreshold));
        }
      }
    }

    waitUntilActiveLoadIsIdle(TimeUnit.SECONDS.toMillis(60));
    assertCount(LOW_SPACE_RETRY_MEASUREMENT, POINT_COUNT);
  }

  @Test
  public void testTsFileDroppedIntoActiveListeningDirIsStillLoaded() throws Exception {
    final File tsFile = new File(tmpDir, "3-0-0-0.tsfile");
    generateTsFile(tsFile, LOCALLY_DROPPED_SCHEMA);

    // An operator may place a TsFile directly into the active listening directory. Such a file has
    // no user attribute and must still be loaded, with the default user, because writing it to the
    // DataNode file system is already a privileged operation.
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    final File pendingDir = getActiveLoadPendingDir(dataNode);
    Files.createDirectories(pendingDir.toPath());
    // The staging copy must not end with ".tsfile", otherwise the scanner could pick it up while it
    // is still being copied.
    final File staging = new File(pendingDir, "staging-" + tsFile.getName() + ".tmp");
    Files.copy(tsFile.toPath(), staging.toPath(), StandardCopyOption.REPLACE_EXISTING);
    Files.move(
        staging.toPath(),
        new File(pendingDir, tsFile.getName()).toPath(),
        StandardCopyOption.ATOMIC_MOVE);

    assertCountEventually(LOCALLY_DROPPED_MEASUREMENT, POINT_COUNT, TimeUnit.SECONDS.toMillis(60));
  }

  @Test
  public void testTsFileDroppedIntoAttributeDirectoryWithoutUserIsStillLoaded() throws Exception {
    final File tsFile = new File(tmpDir, "4-0-0-0.tsfile");
    generateTsFile(tsFile, LOCALLY_DROPPED_WITH_OPTIONS_SCHEMA);

    // A locally dropped file may carry recognized LOAD options, e.g. verify=false, without a user
    // attribute. It is not a receiver handoff, so it must still be loaded with the default user.
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    final File attributeDir = new File(getActiveLoadPendingDir(dataNode), "verify-false");
    Files.createDirectories(attributeDir.toPath());
    final File staging = new File(attributeDir, "staging-" + tsFile.getName() + ".tmp");
    Files.copy(tsFile.toPath(), staging.toPath(), StandardCopyOption.REPLACE_EXISTING);
    Files.move(
        staging.toPath(),
        new File(attributeDir, tsFile.getName()).toPath(),
        StandardCopyOption.ATOMIC_MOVE);

    assertCountEventually(
        LOCALLY_DROPPED_WITH_OPTIONS_MEASUREMENT, POINT_COUNT, TimeUnit.SECONDS.toMillis(60));
  }

  private static void prepareSchema() throws Exception {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database " + DATABASE);
      statement.execute(
          String.format(
              "create timeseries %s.%s %s",
              DEVICE, NO_WRITE_MEASUREMENT, NO_WRITE_SCHEMA.getType()));
      statement.execute(
          String.format(
              "create timeseries %s.%s %s", DEVICE, WRITE_MEASUREMENT, WRITE_SCHEMA.getType()));
      statement.execute(
          String.format(
              "create timeseries %s.%s %s",
              DEVICE, LOCALLY_DROPPED_MEASUREMENT, LOCALLY_DROPPED_SCHEMA.getType()));
      statement.execute(
          String.format(
              "create timeseries %s.%s %s",
              DEVICE,
              LOCALLY_DROPPED_WITH_OPTIONS_MEASUREMENT,
              LOCALLY_DROPPED_WITH_OPTIONS_SCHEMA.getType()));
      statement.execute(
          String.format(
              "create timeseries %s.%s %s",
              DEVICE, LOW_SPACE_RETRY_MEASUREMENT, LOW_SPACE_RETRY_SCHEMA.getType()));
    }
  }

  private static void generateTsFile(final File tsFile, final IMeasurementSchema schema)
      throws Exception {
    try (final TsFileGenerator generator = new TsFileGenerator(tsFile)) {
      generator.registerTimeseries(DEVICE, Collections.singletonList(schema));
      generator.generateData(DEVICE, POINT_COUNT, TIME_PARTITION_INTERVAL / 10, false);
    }
  }

  /**
   * Sends a TsFile to the DataNode pipe receiver with the given load strategy and returns the seal
   * status. The handshake carries a cluster id different from the receiver's, so the receiver
   * treats the sender as a remote cluster.
   */
  private static TPipeTransferResp sendTsFile(
      final File tsFile, final String user, final boolean asyncLoadStrategy) throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TSOpenSessionResp openSessionResp = client.openSession(buildOpenSessionReq(user));
      Assert.assertEquals(
          "Failed to open the session of " + user + ": " + openSessionResp.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          openSessionResp.getStatus().getCode());

      try {
        final TPipeTransferResp handshakeResp =
            client.pipeTransfer(buildHandshakeReq(user, asyncLoadStrategy));
        Assert.assertEquals(
            "Handshake failed: " + handshakeResp.getStatus(),
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            handshakeResp.getStatus().getCode());

        final String fileName = tsFile.getName();
        final TPipeTransferResp pieceResp =
            client.pipeTransfer(
                PipeTransferTsFilePieceReq.toTPipeTransferReq(
                    fileName, 0L, Files.readAllBytes(tsFile.toPath())));
        Assert.assertEquals(
            "File piece rejected: " + pieceResp.getStatus(),
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            pieceResp.getStatus().getCode());

        return client.pipeTransfer(
            PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                fileName, tsFile.length(), DATABASE));
      } finally {
        client.closeSession(new TSCloseSessionReq(openSessionResp.getSessionId()));
      }
    }
  }

  private static TSOpenSessionReq buildOpenSessionReq(final String user) {
    return buildOpenSessionReq(user, PASSWORD);
  }

  private static TSOpenSessionReq buildOpenSessionReq(final String user, final String password) {
    final TSOpenSessionReq req = new TSOpenSessionReq();
    req.setClient_protocol(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
    req.setUsername(user);
    req.setPassword(password);
    req.setZoneId(ZoneId.systemDefault().toString());
    req.putToConfiguration("version", IoTDBConstant.ClientVersion.V_1_0.toString());
    req.putToConfiguration("sql_dialect", "tree");
    return req;
  }

  private static TPipeTransferReq buildHandshakeReq(
      final String user, final boolean asyncLoadStrategy) throws IOException {
    return buildHandshakeReq(user, PASSWORD, asyncLoadStrategy);
  }

  private static TPipeTransferReq buildHandshakeReq(
      final String user, final String password, final boolean asyncLoadStrategy)
      throws IOException {
    final Map<String, String> params = new HashMap<>();
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, SENDER_CLUSTER_ID);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, user);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, password);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_LOAD_TSFILE_STRATEGY,
        asyncLoadStrategy
            ? PipeSinkConstant.CONNECTOR_LOAD_TSFILE_STRATEGY_ASYNC_VALUE
            : PipeSinkConstant.CONNECTOR_LOAD_TSFILE_STRATEGY_SYNC_VALUE);
    return PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(params);
  }

  private static int getDataNodeId(final Statement statement) throws Exception {
    try (final ResultSet resultSet = statement.executeQuery("show datanodes")) {
      Assert.assertTrue("The test requires a running DataNode", resultSet.next());
      return resultSet.getInt("NodeID");
    }
  }

  private static void setDataNodeConfiguration(
      final Statement statement, final int nodeId, final String value) throws Exception {
    statement.execute(
        String.format(
            "SET CONFIGURATION \"disk_space_warning_threshold\"=\"%s\" ON %s", value, nodeId));
  }

  private static File findFile(final File root, final String fileName) {
    if (root == null || !root.exists()) {
      return null;
    }
    if (root.isFile()) {
      return fileName.equals(root.getName()) ? root : null;
    }

    final File[] children = root.listFiles();
    if (children == null) {
      return null;
    }
    for (final File child : children) {
      final File file = findFile(child, fileName);
      if (file != null) {
        return file;
      }
    }
    return null;
  }

  private static void assertSealAccepted(
      final File tsFile, final String user, final boolean asyncLoadStrategy) throws Exception {
    final TPipeTransferResp resp = sendTsFile(tsFile, user, asyncLoadStrategy);
    Assert.assertEquals(
        "The asynchronous load should be accepted and authorized when it is executed: "
            + resp.getStatus(),
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        resp.getStatus().getCode());
  }

  private static void assertSealRejected(
      final File tsFile, final String user, final boolean asyncLoadStrategy) throws Exception {
    final TPipeTransferResp resp = sendTsFile(tsFile, user, asyncLoadStrategy);
    Assert.assertNotEquals(
        "The load of an account without grants must not be accepted: " + resp.getStatus(),
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        resp.getStatus().getCode());
  }

  private static void waitUntilActiveLoadIsIdle(final long timeoutMs) throws InterruptedException {
    final long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      boolean hasTsFile = false;
      for (final DataNodeWrapper dataNode : EnvFactory.getEnv().getDataNodeWrapperList()) {
        if (containsTsFile(getActiveLoadPendingDir(dataNode))) {
          hasTsFile = true;
          break;
        }
      }
      if (!hasTsFile) {
        return;
      }
      Thread.sleep(500L);
    }
    Assert.fail("Timed out waiting for the active load pending directories to become empty");
  }

  private static File getActiveLoadPendingDir(final DataNodeWrapper dataNode) {
    return new File(
        dataNode.getNodePath()
            + File.separator
            + "ext"
            + File.separator
            + "load"
            + File.separator
            + "pending");
  }

  private static boolean containsTsFile(final File root) {
    if (root == null || !root.exists()) {
      return false;
    }
    if (root.isFile()) {
      return root.getName().endsWith(".tsfile");
    }

    final File[] children = root.listFiles();
    if (children == null) {
      return false;
    }
    for (final File child : children) {
      if (containsTsFile(child)) {
        return true;
      }
    }
    return false;
  }

  private static void assertCount(final String measurement, final long expected) throws Exception {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet resultSet =
            statement.executeQuery(
                String.format("select count(%s) from %s", measurement, DEVICE))) {
      Assert.assertTrue(resultSet.next());
      Assert.assertEquals(
          "Unexpected number of points written to " + measurement, expected, resultSet.getLong(1));
    }
  }

  private static void assertCountEventually(
      final String measurement, final long expected, final long timeoutMs) throws Exception {
    final long deadline = System.currentTimeMillis() + timeoutMs;
    AssertionError lastError = null;
    while (System.currentTimeMillis() < deadline) {
      try {
        assertCount(measurement, expected);
        return;
      } catch (final AssertionError e) {
        lastError = e;
      }
      Thread.sleep(500L);
    }
    if (lastError != null) {
      throw lastError;
    }
    Assert.fail("Timed out waiting for " + expected + " points of " + measurement);
  }
}
