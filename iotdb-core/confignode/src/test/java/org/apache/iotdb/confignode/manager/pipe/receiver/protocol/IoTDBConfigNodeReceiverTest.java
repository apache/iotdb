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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.confignode.manager.pipe.receiver.protocol;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTTLPlan;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV1Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV2Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigPlanReq;
import org.apache.iotdb.confignode.service.ConfigNode;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class IoTDBConfigNodeReceiverTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private ConfigNode originalConfigNode;

  @Before
  public void setUp() {
    originalConfigNode = ConfigNode.getInstance();
    final ConfigNode configNode = new ConfigNode();
    configNode.setConfigManager(Mockito.mock(ConfigManager.class));
  }

  @After
  public void tearDown() {
    ConfigNode.setInstance(originalConfigNode);
  }

  @Test
  public void testHandshakeAuthenticationUsesPeriodicVerification() {
    Assert.assertTrue(IoTDBConfigNodeReceiver.shouldLogin(true, false, false, -1));
    Assert.assertFalse(IoTDBConfigNodeReceiver.shouldLogin(true, false, false, 300_000));
    Assert.assertTrue(IoTDBConfigNodeReceiver.shouldLogin(true, true, false, 300_000));
  }

  @Test
  public void testSessionAuthenticationDoesNotUsePipeCredentialVerification() {
    Assert.assertFalse(IoTDBConfigNodeReceiver.shouldLogin(false, true, true, -1));
    Assert.assertTrue(IoTDBConfigNodeReceiver.shouldLogin(false, false, false, -1));
  }

  @Test
  public void testRejectsNestedCompressedRequest() throws Exception {
    final TPipeTransferReq handshakeRequest =
        PipeTransferConfigNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq nestedCompressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshakeRequest, Collections.emptyList());
    final TPipeTransferReq compressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(
            nestedCompressedRequest, Collections.emptyList());

    final TPipeTransferResp response =
        new TestingConfigNodeReceiver(temporaryFolder.newFolder("receiver"))
            .receive(compressedRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertEquals(
        PipeMessages.MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889,
        response.getStatus().getMessage());
  }

  @Test
  public void testRejectedV1HandshakeClearsCredentialsBeforeCompressedConfigRequest()
      throws Exception {
    final TestingConfigNodeReceiver receiver =
        new TestingConfigNodeReceiver(temporaryFolder.newFolder("receiver"));
    final Map<String, String> handshakeParams = new HashMap<>();
    handshakeParams.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, "sender-cluster");
    handshakeParams.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    handshakeParams.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, "root");
    handshakeParams.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, "root");

    final TPipeTransferResp v2HandshakeResponse =
        receiver.receive(PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(handshakeParams));

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(), v2HandshakeResponse.getStatus().getCode());
    Assert.assertTrue(receiver.hasPipeHandshakeCredential());

    try {
      final TPipeTransferResp v1HandshakeResponse =
          receiver.receive(
              PipeTransferConfigNodeHandshakeV1Req.toTPipeTransferReq(
                  CommonDescriptor.getInstance().getConfig().getTimestampPrecision()));

      Assert.assertEquals(
          TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(),
          v1HandshakeResponse.getStatus().getCode());
      Assert.assertFalse(receiver.hasPipeHandshakeCredential());

      final TPipeTransferReq compressedConfigRequest =
          PipeTransferCompressedReq.toTPipeTransferReq(
              PipeTransferConfigPlanReq.toTPipeTransferReq(new SetTTLPlan(1L, "root.test")),
              Collections.emptyList());
      Assert.assertTrue(
          PipeTransferCompressedReq.getMaxDecompressedLengthInBytes(compressedConfigRequest)
              <= PipeConfig.getInstance()
                  .getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes());

      final TPipeTransferResp compressedConfigResponse = receiver.receive(compressedConfigRequest);

      Assert.assertEquals(
          TSStatusCode.NOT_LOGIN.getStatusCode(), compressedConfigResponse.getStatus().getCode());
    } finally {
      receiver.handleExit();
    }
  }

  private static class TestingConfigNodeReceiver extends IoTDBConfigNodeReceiver {

    private final File receiverFileBaseDir;

    private TestingConfigNodeReceiver(final File receiverFileBaseDir) throws IOException {
      this.receiverFileBaseDir = receiverFileBaseDir;
      final File existingReceiverDir = new File(receiverFileBaseDir, "existing");
      if (!existingReceiverDir.mkdir()) {
        throw new IOException("Failed to create the temporary receiver directory");
      }
      receiverFileDirWithIdSuffix.set(existingReceiverDir);
      hasPipeHandshakeCredential = true;
    }

    private boolean hasPipeHandshakeCredential() {
      return hasPipeHandshakeCredential;
    }

    @Override
    protected String getClusterId() {
      return "receiver-cluster";
    }

    @Override
    protected String getReceiverFileBaseDir() {
      return receiverFileBaseDir.getAbsolutePath();
    }

    @Override
    protected TSStatus login() {
      return org.apache.iotdb.rpc.RpcUtils.SUCCESS_STATUS;
    }
  }
}
