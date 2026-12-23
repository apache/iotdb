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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV1Req;
import org.apache.iotdb.confignode.service.ConfigNode;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.util.Collections;

public class IoTDBConfigNodeReceiverTest {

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
  public void testRejectsNestedCompressedRequest() throws Exception {
    final TPipeTransferReq handshakeRequest =
        PipeTransferConfigNodeHandshakeV1Req.toTPipeTransferReq(
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    final TPipeTransferReq nestedCompressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(handshakeRequest, Collections.emptyList());
    final TPipeTransferReq compressedRequest =
        PipeTransferCompressedReq.toTPipeTransferReq(
            nestedCompressedRequest, Collections.emptyList());

    final TPipeTransferResp response = new TestingConfigNodeReceiver().receive(compressedRequest);

    Assert.assertEquals(
        TSStatusCode.PIPE_TYPE_ERROR.getStatusCode(), response.getStatus().getCode());
    Assert.assertEquals(
        PipeMessages.MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889,
        response.getStatus().getMessage());
  }

  private static class TestingConfigNodeReceiver extends IoTDBConfigNodeReceiver {

    private TestingConfigNodeReceiver() {
      receiverFileDirWithIdSuffix.set(new File("."));
      hasPipeHandshakeCredential = true;
    }
  }
}
