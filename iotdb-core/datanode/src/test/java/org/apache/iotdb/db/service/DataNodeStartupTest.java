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

package org.apache.iotdb.db.service;

import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.exception.StartupException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.rpc.RpcSslUtils;

import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.SSLHandshakeException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

public class DataNodeStartupTest {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testHandshakeFailureStopsConfigurationRetriesAtAnyDepth() {
    SSLHandshakeException handshake = new SSLHandshakeException("Certificate mismatch");
    handshake.initCause(new CertificateException());
    TTransportException direct = new TTransportException(handshake);
    assertHandshakeFailure(direct);
    assertHandshakeFailure(new TException(direct));
    assertHandshakeFailure(new ClientManagerException(new TException(direct)));
  }

  private static void assertHandshakeFailure(Exception failure) {
    StartupException startup =
        assertThrows(StartupException.class, () -> DataNode.checkConfigurationPullFailure(failure));
    assertEquals(DataNodeMiscMessages.CANNOT_SSL_HANDSHAKE_WITH_CN_LEADER, startup.getMessage());
    assertSame(failure, startup.getCause());
  }

  @Test
  public void testTransientNetworkFailuresStillAllowRetry() throws StartupException {
    DataNode.checkConfigurationPullFailure(new TTransportException(new SocketTimeoutException()));
    DataNode.checkConfigurationPullFailure(
        new ClientManagerException(new TException(new SocketTimeoutException())));
    DataNode.checkConfigurationPullFailure(
        new ClientManagerException(new TException(new ConnectException())));
  }

  @Test
  public void testInvalidTrustStoreStopsConfigurationRetries() throws IOException {
    Path store = temporaryFolder.newFile("invalid.jks").toPath();
    Files.writeString(store, "invalid trust store");
    TTransportException transport =
        assertThrows(
            TTransportException.class,
            () ->
                RpcSslUtils.setTrustStore(
                    RpcSslUtils.createTSSLTransportParameters(), store.toString(), "password"));
    // tryToConnect forwards the transport cause, then borrowClient wraps the TException.
    TException connection = new TException(transport.getCause());
    assertConnectionFailure(new ClientManagerException(connection));
    assertConnectionFailure(new ClientManagerException(new RuntimeException(connection)));
  }

  private static void assertConnectionFailure(Exception failure) {
    StartupException startup =
        assertThrows(StartupException.class, () -> DataNode.checkConfigurationPullFailure(failure));
    assertEquals(DataNodeMiscMessages.CANNOT_CONNECT_TO_CN_LEADER, startup.getMessage());
    assertSame(failure, startup.getCause());
  }
}
