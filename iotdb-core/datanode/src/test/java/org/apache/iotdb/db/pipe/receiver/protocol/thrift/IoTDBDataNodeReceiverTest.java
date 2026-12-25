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

package org.apache.iotdb.db.pipe.receiver.protocol.thrift;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressor;
import org.apache.iotdb.commons.pipe.sink.compressor.PipeCompressorFactory;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapPseudoTPipeTransferRequest;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV1Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferPlanNodeReq;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metedata.write.CreateTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadTsFileLoader;
import org.apache.iotdb.db.storageengine.load.config.LoadTsFileConfigurator;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.commons.io.FileUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class IoTDBDataNodeReceiverTest {

  @Test
  public void testRatisRejectsInsertionInPlanNodeRequests() throws Exception {
    final String originalProtocol =
        IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass();
    try {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
      for (final PlanNode node : insertionPlans()) {
        assertPlanRequestEnvelopes(node, true);
      }
    } finally {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(originalProtocol);
    }
  }

  @Test
  public void testRatisAllowsMetadataAndDeletionPlanNodeRequests() throws Exception {
    final String originalProtocol =
        IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass();
    try {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
      assertPlanRequestEnvelopes(
          new DeleteDataNode(
              new PlanNodeId("delete"),
              Collections.singletonList(new MeasurementPath("root.sg.d.s")),
              0,
              1),
          false);
      assertPlanRequestEnvelopes(
          new CreateTimeSeriesNode(
              new PlanNodeId("schema"),
              new MeasurementPath("root.sg.d.s"),
              TSDataType.INT32,
              TSEncoding.PLAIN,
              CompressionType.UNCOMPRESSED,
              null,
              null,
              null,
              null),
          false);
    } finally {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(originalProtocol);
    }
  }

  @Test
  public void testNonRatisAllowsInsertionPlanNodeRequests() throws Exception {
    final String originalProtocol =
        IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass();
    try {
      for (final String protocol :
          new String[] {
            ConsensusFactory.IOT_CONSENSUS,
            ConsensusFactory.IOT_CONSENSUS_V2,
            ConsensusFactory.SIMPLE_CONSENSUS
          }) {
        IoTDBDescriptor.getInstance().getConfig().setDataRegionConsensusProtocolClass(protocol);
        for (final PlanNode node : insertionPlans()) {
          assertPlanRequestEnvelopes(node, false);
        }
      }
    } finally {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(originalProtocol);
    }
  }

  @Test
  public void testReceiverRejectsRequestWithMismatchedCrcBeforeDispatch() throws Exception {
    final TPipeTransferReq request =
        PipeTransferPlanNodeReq.toTPipeTransferReq(insertionPlans().get(0));
    PipeTransferIntegrityUtils.setCrc32(request);
    final byte[] corruptedBody = request.getBody().clone();
    corruptedBody[corruptedBody.length - 1] ^= 1;
    request.setBody(corruptedBody);

    final TPipeTransferResp response = new AdmissionTestReceiver().receive(request);

    Assert.assertEquals(
        TSStatusCode.PIPE_TRANSFER_FILE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertTrue(PipeTransferIntegrityUtils.isCrcMismatch(response.getStatus().getMessage()));
  }

  @Test
  public void testReceiverRejectsSliceWithMismatchedCrcBeforeReassembly() throws Exception {
    final TPipeTransferReq originalRequest =
        PipeTransferPlanNodeReq.toTPipeTransferReq(insertionPlans().get(0));
    final ByteBuffer body = originalRequest.body.duplicate();
    final int midpoint = body.limit() / 2;
    final PipeTransferSliceReq firstSlice =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, originalRequest.getType(), 0, 2, body, 0, midpoint);
    PipeTransferIntegrityUtils.setCrc32(firstSlice);
    final PipeTransferSliceReq secondSlice =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, originalRequest.getType(), 1, 2, body, midpoint, body.limit());
    PipeTransferIntegrityUtils.setCrc32(secondSlice);

    final AdmissionTestReceiver receiver = new AdmissionTestReceiver();
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        receiver.receive(firstSlice).getStatus().getCode());

    final byte[] corruptedBody = secondSlice.getBody().clone();
    corruptedBody[corruptedBody.length - 9] ^= 1;
    secondSlice.setBody(corruptedBody);
    final TPipeTransferResp response = receiver.receive(secondSlice);

    Assert.assertEquals(
        TSStatusCode.PIPE_TRANSFER_FILE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertTrue(PipeTransferIntegrityUtils.isCrcMismatch(response.getStatus().getMessage()));
    Assert.assertEquals(0, receiver.executionAttempts);
  }

  @Test
  public void testReceiverRejectsCompressedRequestWithMismatchedCrc() throws Exception {
    final AdmissionTestReceiver receiver = new AdmissionTestReceiver();
    final TPipeTransferReq originalRequest =
        PipeTransferPlanNodeReq.toTPipeTransferReq(insertionPlans().get(0));
    PipeTransferIntegrityUtils.setCrc32(originalRequest);
    final TPipeTransferReq compressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(
            originalRequest,
            Collections.singletonList(
                PipeCompressorFactory.getCompressor(
                    PipeCompressor.PipeCompressionType.GZIP.getIndex())));
    final byte[] corruptedBody = compressedRequest.getBody().clone();
    corruptedBody[corruptedBody.length - 1] ^= 1;
    compressedRequest.setBody(corruptedBody);

    final TPipeTransferResp response = receiver.receive(compressedRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TRANSFER_FILE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertTrue(PipeTransferIntegrityUtils.isCrcMismatch(response.getStatus().getMessage()));
    Assert.assertEquals(0, receiver.executionAttempts);
  }

  @Test
  public void testReceiverRejectsNestedCompressedRequest() throws Exception {
    TPipeTransferReq nestedRequest =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    for (int i = 0; i < 8; i++) {
      nestedRequest =
          PipeTransferCompressedReq.toTPipeTransferReq(nestedRequest, Collections.emptyList());
    }
    final TPipeTransferReq airGapRequest =
        new AirGapPseudoTPipeTransferRequest()
            .setStrictUnidirectional(true)
            .setVersion(nestedRequest.getVersion())
            .setType(nestedRequest.getType())
            .setBody(nestedRequest.body.duplicate());

    final TPipeTransferResp response = new TestingDataNodeReceiver().receive(airGapRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertEquals(
        UtilMessages.MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889,
        response.getStatus().getMessage());
  }

  @Test
  public void testReceiverRejectsCompressedRequestNestedThroughSlice() throws Exception {
    final TPipeTransferReq handshake =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq nestedCompressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshake, Collections.emptyList());
    final ByteBuffer nestedCompressedBody = nestedCompressedRequest.body.duplicate();
    final int midpoint = nestedCompressedBody.limit() / 2;
    final PipeTransferSliceReq sliceRequest =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, nestedCompressedRequest.getType(), 0, 2, nestedCompressedBody, 0, midpoint);
    final TPipeTransferReq compressedSliceRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(sliceRequest, Collections.emptyList());
    final TPipeTransferReq airGapRequest =
        new AirGapPseudoTPipeTransferRequest()
            .setStrictUnidirectional(true)
            .setVersion(compressedSliceRequest.getVersion())
            .setType(compressedSliceRequest.getType())
            .setBody(compressedSliceRequest.body.duplicate());

    final TPipeTransferResp response = new TestingDataNodeReceiver().receive(airGapRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertEquals(
        UtilMessages.MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889,
        response.getStatus().getMessage());
  }

  @Test
  public void testReceiverRejectsExcessivelyNestedSliceRequest() throws Exception {
    TPipeTransferReq nestedRequest =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    for (int i = 0; i <= IoTDBDataNodeReceiver.MAX_NESTED_REQUEST_DEPTH; ++i) {
      final ByteBuffer nestedBody = nestedRequest.body.duplicate();
      nestedRequest =
          PipeTransferSliceReq.toTPipeTransferReq(
              1, nestedRequest.getType(), 0, 1, nestedBody, 0, nestedBody.remaining());
    }

    final TPipeTransferResp response = new TestingDataNodeReceiver().receive(nestedRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertEquals(
        UtilMessages.MESSAGE_NESTED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_BD9FE947,
        response.getStatus().getMessage());
  }

  @Test
  public void testCompressedRequestNestedThroughTopLevelSliceReachesHandshakeHandler()
      throws Exception {
    final TPipeTransferReq handshake =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq compressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshake, Collections.emptyList());
    final ByteBuffer compressedBody = compressedRequest.body.duplicate();
    final PipeTransferSliceReq sliceRequest =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, compressedRequest.getType(), 0, 1, compressedBody, 0, compressedBody.remaining());
    final TPipeTransferReq airGapRequest =
        new AirGapPseudoTPipeTransferRequest()
            .setStrictUnidirectional(true)
            .setVersion(sliceRequest.getVersion())
            .setType(sliceRequest.getType())
            .setBody(sliceRequest.body.duplicate());

    final TPipeTransferResp response = new TestingDataNodeReceiver().receive(airGapRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(), response.getStatus().getCode());
  }

  @Test
  public void testAirGapCompressedHandshakeWithinConfiguredLimitReachesHandshakeHandler()
      throws Exception {
    final TPipeTransferReq handshake =
        PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq compressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshake, Collections.emptyList());
    final TPipeTransferReq airGapRequest =
        new AirGapPseudoTPipeTransferRequest()
            .setVersion(compressedRequest.getVersion())
            .setType(compressedRequest.getType())
            .setBody(compressedRequest.body.duplicate());

    final TPipeTransferResp response = new TestingDataNodeReceiver().receive(airGapRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(), response.getStatus().getCode());
  }

  @Test
  public void testUnauthenticatedAirGapCompressedRequestUsesConfiguredLengthLimit()
      throws Exception {
    final var commonConfig = CommonDescriptor.getInstance().getConfig();
    final int originalLimit =
        commonConfig.getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes();
    final int configuredLimit = 1024;
    try {
      commonConfig.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(
          configuredLimit);
      final TPipeTransferReq oversizedHandshake =
          PipeTransferDataNodeHandshakeV1Req.toTPipeTransferReq(
              CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
      oversizedHandshake.setBody(new byte[configuredLimit + 1]);
      final TPipeTransferReq compressedRequest =
          PipeTransferCompressedReq.toTPipeTransferReq(oversizedHandshake, Collections.emptyList());
      final TPipeTransferReq airGapRequest =
          new AirGapPseudoTPipeTransferRequest()
              .setStrictUnidirectional(true)
              .setVersion(compressedRequest.getVersion())
              .setType(compressedRequest.getType())
              .setBody(compressedRequest.body.duplicate());

      final TPipeTransferResp response = new TestingDataNodeReceiver().receive(airGapRequest);

      Assert.assertEquals(
          TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
      Assert.assertEquals(
          String.format(
              DataNodePipeMessages
                  .MESSAGE_UNAUTHENTICATED_COMPRESSED_PIPE_TRANSFER_REQUEST_EXCEEDS_THE_CONFIGURED_LIMIT_OF_ARG_BYTES_B79A943F,
              configuredLimit),
          response.getStatus().getMessage());
    } finally {
      commonConfig.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(
          originalLimit);
    }
  }

  private static class TestingDataNodeReceiver extends IoTDBDataNodeReceiver {

    @Override
    protected void closeSession() {
      // Avoid touching SessionManager in this unit test.
    }
  }

  private List<PlanNode> insertionPlans() throws Exception {
    final InsertRowNode row =
        new InsertRowNode(
            new PlanNodeId("row"),
            new PartialPath("root.sg.d"),
            false,
            new String[] {"s"},
            new TSDataType[] {TSDataType.INT32},
            1L,
            new Object[] {1},
            false);
    return Arrays.asList(
        row,
        new InsertRowsNode(
            new PlanNodeId("rows"), Collections.singletonList(0), Collections.singletonList(row)),
        new InsertTabletNode(
            new PlanNodeId("tablet"),
            new PartialPath("root.sg.d"),
            false,
            new String[] {"s"},
            new TSDataType[] {TSDataType.INT32},
            new long[] {1},
            null,
            new Object[] {new int[] {1}},
            1));
  }

  private void assertPlanRequestEnvelopes(final PlanNode node, final boolean rejected)
      throws Exception {
    final AdmissionTestReceiver receiver = new AdmissionTestReceiver();
    final int expectedCode =
        rejected
            ? TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode()
            : TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode();
    Assert.assertEquals(
        expectedCode,
        receiver.receive(PipeTransferPlanNodeReq.toTPipeTransferReq(node)).getStatus().getCode());

    final TPipeTransferReq plain = PipeTransferPlanNodeReq.toTPipeTransferReq(node);
    final TPipeTransferReq airGap =
        new AirGapPseudoTPipeTransferRequest()
            .setVersion(plain.getVersion())
            .setType(plain.getType())
            .setBody(plain.body.duplicate());
    Assert.assertEquals(expectedCode, receiver.receive(airGap).getStatus().getCode());
    final TPipeTransferReq compressedPayload = PipeTransferPlanNodeReq.toTPipeTransferReq(node);
    PipeTransferIntegrityUtils.setCrc32(compressedPayload);
    final TPipeTransferReq compressedReq =
        PipeTransferCompressedReq.toTPipeTransferReq(
            compressedPayload,
            Collections.singletonList(
                PipeCompressorFactory.getCompressor(
                    PipeCompressor.PipeCompressionType.GZIP.getIndex())));
    Assert.assertEquals(expectedCode, receiver.receive(compressedReq).getStatus().getCode());

    final TPipeTransferReq sliced = PipeTransferPlanNodeReq.toTPipeTransferReq(node);
    PipeTransferIntegrityUtils.setCrc32(sliced);
    final ByteBuffer body = sliced.body.duplicate();
    final int midpoint = body.limit() / 2;
    final PipeTransferSliceReq firstSlice =
        PipeTransferSliceReq.toTPipeTransferReq(1, sliced.getType(), 0, 2, body, 0, midpoint);
    PipeTransferIntegrityUtils.setCrc32(firstSlice);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        receiver.receive(firstSlice).getStatus().getCode());
    final PipeTransferSliceReq secondSlice =
        PipeTransferSliceReq.toTPipeTransferReq(
            1, sliced.getType(), 1, 2, body, midpoint, body.limit());
    PipeTransferIntegrityUtils.setCrc32(secondSlice);
    Assert.assertEquals(expectedCode, receiver.receive(secondSlice).getStatus().getCode());
    Assert.assertEquals(rejected ? 0 : 4, receiver.executionAttempts);
  }

  private static class AdmissionTestReceiver extends IoTDBDataNodeReceiver {
    private int executionAttempts;

    private AdmissionTestReceiver() {
      hasPipeHandshakeCredential = true;
    }

    @Override
    protected TSStatus loginIfNecessary() {
      // Record arrival at statement execution without starting a cluster or writing data.
      executionAttempts++;
      return new TSStatus(TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode());
    }
  }

  @Test
  public void testAsyncTakeoverRejectsStructureCorruption() {
    final TSStatus structureFailure =
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode())
            .setMessage(PipeTransferIntegrityUtils.STRUCTURE_CORRUPTION_MARKER);
    Assert.assertFalse(
        IoTDBDataNodeReceiver.shouldTakeOverToAsyncLoad(structureFailure, false, true, true, true));
  }

  @Test
  public void testAsyncLoadStrategyIsPreserved() {
    Assert.assertTrue(IoTDBDataNodeReceiver.shouldLoadTsFileAsynchronously(true));
    Assert.assertFalse(IoTDBDataNodeReceiver.shouldLoadTsFileAsynchronously(false));
  }

  @Test
  public void testStructureFailureArchiveIsIndependentOfReceiverRetry() throws Exception {
    final var config = IoTDBDescriptor.getInstance().getConfig();
    final String originalFailDir = config.getLoadActiveListeningFailDir();
    final long originalFailDirMaxSize = config.getLoadActiveListeningFailDirMaxSizeInBytes();
    final Path tempDirectory = Files.createTempDirectory("pipe-structure-archive-test");
    final Path failDirectory = tempDirectory.resolve("failed");
    final Path receiverDirectory = Files.createDirectory(tempDirectory.resolve("receiver"));
    final Path receiverFile = receiverDirectory.resolve("source.tsfile");
    final byte[] originalContents = new byte[] {1, 2, 3};
    try {
      config.setLoadActiveListeningFailDir(failDirectory.toString());
      config.setLoadActiveListeningFailDirMaxSizeInBytes(0);
      Files.write(receiverFile, originalContents);

      Assert.assertTrue(
          new ExposedReceiver()
              .archiveStructureFailure(
                  Collections.singletonList(receiverFile.toString()),
                  new TSStatus(TSStatusCode.PIPE_TRANSFER_FILE_STRUCTURE_CORRUPTION.getStatusCode())
                      .setMessage(PipeTransferIntegrityUtils.STRUCTURE_CORRUPTION_MARKER)));

      final File[] archiveDirectories =
          failDirectory.toFile().listFiles(file -> file.getName().startsWith("pipe-structure-"));
      Assert.assertNotNull(archiveDirectories);
      Assert.assertEquals(1, archiveDirectories.length);
      final Path archivedFile = archiveDirectories[0].toPath().resolve(receiverFile.getFileName());
      Assert.assertTrue(Files.exists(archivedFile));
      Assert.assertFalse(Files.isSameFile(receiverFile, archivedFile));

      Files.write(receiverFile, new byte[] {4, 5, 6});
      Assert.assertArrayEquals(originalContents, Files.readAllBytes(archivedFile));
    } finally {
      config.setLoadActiveListeningFailDir(originalFailDir);
      config.setLoadActiveListeningFailDirMaxSizeInBytes(originalFailDirMaxSize);
      FileUtils.deleteDirectory(tempDirectory.toFile());
    }
  }

  @Test
  public void testStructureFailureArchivingDoesNotWaitForLoaderClassMonitor() throws Exception {
    final var config = IoTDBDescriptor.getInstance().getConfig();
    final String originalFailDir = config.getLoadActiveListeningFailDir();
    final long originalFailDirMaxSize = config.getLoadActiveListeningFailDirMaxSizeInBytes();
    final Path tempDirectory = Files.createTempDirectory("pipe-structure-lock-test");
    final Path failDirectory = tempDirectory.resolve("failed");
    final Path receiverDirectory = Files.createDirectory(tempDirectory.resolve("receiver"));
    final Path receiverFile = receiverDirectory.resolve("source.tsfile");
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      config.setLoadActiveListeningFailDir(failDirectory.toString());
      config.setLoadActiveListeningFailDirMaxSizeInBytes(0);
      Files.write(receiverFile, new byte[] {1, 2, 3});

      synchronized (ActiveLoadTsFileLoader.class) {
        Assert.assertTrue(
            executor
                .submit(
                    () ->
                        new ExposedReceiver()
                            .archiveStructureFailure(
                                Collections.singletonList(receiverFile.toString()),
                                new TSStatus(
                                        TSStatusCode.PIPE_TRANSFER_FILE_STRUCTURE_CORRUPTION
                                            .getStatusCode())
                                    .setMessage(
                                        PipeTransferIntegrityUtils.STRUCTURE_CORRUPTION_MARKER)))
                .get(5, TimeUnit.SECONDS));
      }
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      config.setLoadActiveListeningFailDir(originalFailDir);
      config.setLoadActiveListeningFailDirMaxSizeInBytes(originalFailDirMaxSize);
      FileUtils.deleteDirectory(tempDirectory.toFile());
    }
  }

  private static final class ExposedReceiver extends IoTDBDataNodeReceiver {
    private boolean archiveStructureFailure(final List<String> paths, final TSStatus status) {
      return onFileStructureLoadFailure(paths, status);
    }
  }

  @Test
  public void testLoadTsFileSyncStatementUsesTreeDatabaseLevelFromDatabaseName() throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-tree-database-level", ".tsfile");
    try {
      final LoadTsFileStatement statement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              "root.test.sg_0", tsFile.toString(), true, true);

      Assert.assertEquals("root.test.sg_0", statement.getDatabase());
      Assert.assertEquals(2, statement.getDatabaseLevel());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testLoadTsFileAsyncAttributesUseTreeDatabaseLevelFromDatabaseName() throws Exception {
    final Path tsFile = Files.createTempFile("pipe-async-load-tree-database-level", ".tsfile");
    try {
      final Map<String, String> attributes =
          IoTDBDataNodeReceiver.buildLoadTsFileAttributesForAsync(
              "root.test.sg_0", true, false, true);

      Assert.assertEquals(
          "root.test.sg_0", attributes.get(LoadTsFileConfigurator.DATABASE_NAME_KEY));
      Assert.assertEquals("2", attributes.get(LoadTsFileConfigurator.DATABASE_LEVEL_KEY));

      final LoadTsFileStatement statement = LoadTsFileStatement.createUnchecked(tsFile.toString());
      ActiveLoadPathHelper.applyAttributesToStatement(attributes, statement, false);
      Assert.assertEquals("root.test.sg_0", statement.getDatabase());
      Assert.assertEquals(2, statement.getDatabaseLevel());
      Assert.assertTrue(statement.isVerifySchema());
      Assert.assertTrue(statement.isAutoCreateSchema());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testLoadTsFileWaitsForSchemaInSyncAndAsyncModes() throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-wait-for-schema", ".tsfile");
    try {
      final LoadTsFileStatement syncStatement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              "root.test.sg_0", tsFile.toString(), false, false, true);
      Assert.assertTrue(syncStatement.isVerifySchema());
      Assert.assertFalse(syncStatement.isAutoCreateSchema());

      final Map<String, String> asyncAttributes =
          IoTDBDataNodeReceiver.buildLoadTsFileAttributesForAsync(
              "root.test.sg_0", false, false, true, true);
      Assert.assertEquals(
          Boolean.TRUE.toString(), asyncAttributes.get(LoadTsFileConfigurator.VERIFY_KEY));
      Assert.assertEquals(
          Boolean.FALSE.toString(),
          asyncAttributes.get(LoadTsFileConfigurator.AUTO_CREATE_SCHEMA_KEY));

      final LoadTsFileStatement asyncStatement =
          LoadTsFileStatement.createUnchecked(tsFile.toString());
      ActiveLoadPathHelper.applyAttributesToStatement(asyncAttributes, asyncStatement, false);
      Assert.assertTrue(asyncStatement.isVerifySchema());
      Assert.assertFalse(asyncStatement.isAutoCreateSchema());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testLoadTsFileSyncStatementKeepsDefaultDatabaseLevelWhenDatabaseNameIsNull()
      throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-default-database-level", ".tsfile");
    try {
      final LoadTsFileStatement statement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              null, tsFile.toString(), true, true);

      Assert.assertNull(statement.getDatabase());
      Assert.assertEquals(
          IoTDBDescriptor.getInstance().getConfig().getDefaultDatabaseLevel(),
          statement.getDatabaseLevel());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testStatementExceptionLogIsReducedByFailureLocation() {
    final InsertRowStatement firstStatement = new InsertRowStatement();
    firstStatement.setTime(1);
    firstStatement.setValues(new Object[] {"first statement value"});
    final InsertRowStatement secondStatement = new InsertRowStatement();
    secondStatement.setTime(2);
    secondStatement.setValues(new Object[] {"second statement value"});

    final String testId = Long.toString(System.nanoTime());
    final String sameFailureLocation = "sameFailureLocation" + testId;
    Assert.assertTrue(
        IoTDBDataNodeReceiver.shouldLogStatementException(
            firstStatement, newStatementException("first message", sameFailureLocation)));
    Assert.assertFalse(
        IoTDBDataNodeReceiver.shouldLogStatementException(
            secondStatement, newStatementException("second message", sameFailureLocation)));
    Assert.assertTrue(
        IoTDBDataNodeReceiver.shouldLogStatementException(
            secondStatement,
            newStatementException("second message", "differentFailureLocation" + testId)));
    Assert.assertTrue(
        IoTDBDataNodeReceiver.shouldLogStatementException(
            new InsertRowsStatement(),
            newStatementException("second message", sameFailureLocation)));
  }

  @Test
  public void testInsertRowsPipeLoggingStringIsCompact() {
    final InsertRowStatement firstStatement = new InsertRowStatement();
    firstStatement.setTime(1);
    firstStatement.setValues(new Object[] {"first secret value"});
    final InsertRowStatement middleStatement = new InsertRowStatement();
    middleStatement.setTime(2);
    middleStatement.setValues(new Object[] {"middle secret value"});
    final InsertRowStatement lastStatement = new InsertRowStatement();
    lastStatement.setTime(3);
    lastStatement.setValues(new Object[] {"last secret value"});

    final InsertRowsStatement statement = new InsertRowsStatement();
    statement.setInsertRowStatementList(
        Arrays.asList(firstStatement, middleStatement, lastStatement));

    final String pipeLoggingString = statement.getPipeLoggingString();
    Assert.assertTrue(pipeLoggingString.contains("rowCount=3"));
    Assert.assertTrue(pipeLoggingString.contains("firstRow="));
    Assert.assertTrue(pipeLoggingString.contains("time=1"));
    Assert.assertTrue(pipeLoggingString.contains("lastRow="));
    Assert.assertTrue(pipeLoggingString.contains("time=3"));
    Assert.assertFalse(pipeLoggingString.contains("time=2"));
    Assert.assertFalse(pipeLoggingString.contains("first secret value"));
    Assert.assertFalse(pipeLoggingString.contains("middle secret value"));
    Assert.assertFalse(pipeLoggingString.contains("last secret value"));
  }

  private static Exception newStatementException(
      final String message, final String failureLocation) {
    final NullPointerException rootCause = new NullPointerException(message);
    rootCause.setStackTrace(
        new StackTraceElement[] {
          new StackTraceElement(
              IoTDBDataNodeReceiverTest.class.getName(),
              failureLocation,
              "IoTDBDataNodeReceiverTest.java",
              1)
        });
    return new RuntimeException("wrapper " + message, rootCause);
  }

  @Test
  public void testTreeSchemaSnapshotDatabaseIsFilteredByPattern() {
    Assert.assertTrue(
        IoTDBDataNodeReceiver.shouldLoadTreeSchemaSnapshotDatabase("root.ln.**", true, "root.ln"));
    Assert.assertTrue(
        IoTDBDataNodeReceiver.shouldLoadTreeSchemaSnapshotDatabase("root.**", true, "root.db"));
    Assert.assertFalse(
        IoTDBDataNodeReceiver.shouldLoadTreeSchemaSnapshotDatabase("root.ln.**", true, "root.db"));
    Assert.assertFalse(
        IoTDBDataNodeReceiver.shouldLoadTreeSchemaSnapshotDatabase("root.ln.**", false, "root.ln"));
  }

  @Test
  public void testLoadTsFileSyncStatementVerifiesSchemaWhenConvertingType() throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-convert-verify-schema", ".tsfile");
    try {
      final LoadTsFileStatement statement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              "root.test.sg_0", tsFile.toString(), false, true);

      Assert.assertTrue(statement.isConvertOnTypeMismatch());
      Assert.assertTrue(statement.isVerifySchema());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testLoadTsFileSyncStatementCanSkipVerifySchemaWhenNotConvertingType()
      throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-no-convert-no-verify-schema", ".tsfile");
    try {
      final LoadTsFileStatement statement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              "root.test.sg_0", tsFile.toString(), false, false);

      Assert.assertFalse(statement.isConvertOnTypeMismatch());
      Assert.assertFalse(statement.isVerifySchema());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }

  @Test
  public void testClearTreeDatabaseNameForLoadTsFileStatement() throws Exception {
    final Path tsFile = Files.createTempFile("pipe-load-clear-tree-database", ".tsfile");
    try {
      final LoadTsFileStatement statement =
          IoTDBDataNodeReceiver.buildLoadTsFileStatementForSync(
              "root.test.sg_0", tsFile.toString(), true, true);

      IoTDBDataNodeReceiver.clearTreeDatabaseName(statement);

      Assert.assertNull(statement.getDatabase());
      Assert.assertEquals(
          IoTDBDescriptor.getInstance().getConfig().getDefaultDatabaseLevel(),
          statement.getDatabaseLevel());
    } finally {
      Files.deleteIfExists(tsFile);
    }
  }
}
