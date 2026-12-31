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

package org.apache.iotdb.confignode.manager.pipe.sink;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClientManager;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTTLPlan;
import org.apache.iotdb.confignode.manager.pipe.event.PipeConfigRegionWritePlanEvent;
import org.apache.iotdb.confignode.manager.pipe.sink.protocol.IoTDBConfigRegionSink;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.HashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IoTDBConfigRegionSinkTest {

  @Test
  public void testIoTDBSchemaConnector() {
    try (IoTDBConfigRegionSink connector = new IoTDBConfigRegionSink()) {
      connector.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(
                          PipeSinkConstant.CONNECTOR_KEY,
                          BuiltinPipePlugin.IOTDB_LEGACY_PIPE_CONNECTOR.getPipePluginName());
                      put(PipeSinkConstant.CONNECTOR_IOTDB_IP_KEY, "127.0.0.1");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_PORT_KEY, "6668");
                    }
                  })));
    } catch (Exception e) {
      Assert.fail();
    }
  }

  @Test
  public void testIoTDBConfigRegionSinkAcceptsMutualSslParameters() {
    try (IoTDBConfigRegionSink connector = new IoTDBConfigRegionSink()) {
      connector.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(
                          PipeSinkConstant.CONNECTOR_KEY,
                          BuiltinPipePlugin.IOTDB_THRIFT_SSL_CONNECTOR.getPipePluginName());
                      put(PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY, "127.0.0.1:6668");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY, "truststore");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY, "trustpwd");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY, "keystore");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY, "keypwd");
                    }
                  })));
    } catch (Exception e) {
      Assert.fail(e.getMessage());
    }
  }

  @Test
  public void testIoTDBConfigRegionSinkRejectsIncompleteKeyStoreParameters() {
    try (IoTDBConfigRegionSink connector = new IoTDBConfigRegionSink()) {
      connector.validate(
          new PipeParameterValidator(
              new PipeParameters(
                  new HashMap<String, String>() {
                    {
                      put(
                          PipeSinkConstant.CONNECTOR_KEY,
                          BuiltinPipePlugin.IOTDB_THRIFT_SSL_CONNECTOR.getPipePluginName());
                      put(PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY, "127.0.0.1:6668");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY, "truststore");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY, "trustpwd");
                      put(PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY, "keystore");
                    }
                  })));
      Assert.fail();
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains(PipeSinkConstant.SINK_IOTDB_SSL_KEY_STORE_PWD_KEY));
    }
  }

  @Test
  public void testWritePlanIsNotTransferredAfterPipeDrop() throws Exception {
    final TestIoTDBConfigRegionSink sink = new TestIoTDBConfigRegionSink();
    final IoTDBSyncClient client = Mockito.mock(IoTDBSyncClient.class);
    when(sink.clientManager.getClient()).thenReturn(new Pair<>(client, true));

    try {
      sink.transfer(
          new PipeConfigRegionWritePlanEvent(
              new SetTTLPlan(100L, "root.db"),
              "pipeA",
              1L,
              null,
              null,
              null,
              null,
              null,
              null,
              true,
              false));

      Assert.assertEquals("pipeA", sink.checkedPipeName);
      Assert.assertEquals(1L, sink.checkedCreationTime);
      verify(client, never()).pipeTransfer(any(TPipeTransferReq.class));
    } finally {
      sink.close();
    }
  }

  private static class TestIoTDBConfigRegionSink extends IoTDBConfigRegionSink {

    private final IoTDBSyncClientManager clientManager = Mockito.mock(IoTDBSyncClientManager.class);

    private String checkedPipeName;
    private long checkedCreationTime;

    @Override
    protected IoTDBSyncClientManager getClientManager() {
      return clientManager;
    }

    @Override
    public TPipeTransferReq compressIfNeeded(final TPipeTransferReq req) {
      return req;
    }

    @Override
    protected boolean rateLimitIfNeededAndCheckPipeAlive(
        final String pipeName,
        final long creationTime,
        final TEndPoint endPoint,
        final long bytesLength) {
      checkedPipeName = pipeName;
      checkedCreationTime = creationTime;
      return false;
    }
  }
}
