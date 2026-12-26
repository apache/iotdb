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

package org.apache.iotdb.rpc;

import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RpcSslUtilsTest {

  @ClassRule public static final TemporaryFolder FOLDER = new TemporaryFolder();
  private static final String PASSWORD = "test-only";
  private static Path store;
  private static SSLContext sslContext;
  private static ExecutorService peerExecutor;

  @BeforeClass
  public static void setUp() throws Exception {
    store = FOLDER.getRoot().toPath().resolve("loopback.p12");
    Path output = FOLDER.newFile("keytool.log").toPath();
    Path keytool =
        Path.of(
            System.getProperty("java.home"),
            "bin",
            File.separatorChar == '\\' ? "keytool.exe" : "keytool");
    Process keys =
        new ProcessBuilder(
                keytool.toString(),
                "-genkeypair",
                "-alias",
                "loopback",
                "-keyalg",
                "EC",
                "-dname",
                "CN=127.0.0.1",
                "-ext",
                "SAN=ip:127.0.0.1",
                "-validity",
                "2",
                "-storetype",
                "PKCS12",
                "-keystore",
                store.toString(),
                "-storepass",
                PASSWORD)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertTrue(keys.waitFor(30, TimeUnit.SECONDS));
      assertEquals(
          new String(Files.readAllBytes(output), Charset.defaultCharset()), 0, keys.exitValue());
    } finally {
      keys.destroyForcibly();
    }
    sslContext =
        RpcSslUtils.createSSLContext(store.toString(), PASSWORD, store.toString(), PASSWORD);
    peerExecutor = Executors.newCachedThreadPool();
  }

  @AfterClass
  public static void tearDown() {
    if (peerExecutor != null) {
      peerExecutor.shutdownNow();
    }
  }

  @Test
  public void testTlsTransportUsesConfiguredTimeoutsAndEndpointVerification() throws Exception {
    try (SSLServerSocket listener = createServer()) {
      Future<SSLSocket> peer =
          peerExecutor.submit(
              () -> {
                SSLSocket socket = (SSLSocket) listener.accept();
                socket.setSoTimeout(5000);
                socket.startHandshake();
                return socket;
              });
      try (TTransport transport =
          DeepCopyRpcTransportFactory.INSTANCE.getTransport(
              "127.0.0.1",
              listener.getLocalPort(),
              0,
              5000,
              store.toString(),
              PASSWORD,
              "",
              "",
              null)) {
        assertTrue(transport.isOpen());
        TSocket thriftSocket = (TSocket) ((TElasticFramedTransport) transport).getSocket();
        SSLSocket socket = (SSLSocket) thriftSocket.getSocket();
        assertEquals(0, socket.getSoTimeout());
        assertEquals("HTTPS", socket.getSSLParameters().getEndpointIdentificationAlgorithm());
        socket.startHandshake();
        try (SSLSocket accepted = peer.get(10, TimeUnit.SECONDS)) {
          assertTrue(socket.getSession().getPeerCertificates().length > 0);
          assertTrue(accepted.getSession().getCipherSuite().startsWith("TLS_"));
        }
      }
    }
  }

  @Test
  public void testCreateClientSocketRejectsInvalidStore() {
    assertThrows(
        TTransportException.class,
        () -> RpcSslUtils.createClientSocket("127.0.0.1", 1, 0, 500, "", "", "", "", null));
  }

  private static SSLServerSocket createServer() throws IOException {
    SSLServerSocket listener =
        (SSLServerSocket)
            sslContext
                .getServerSocketFactory()
                .createServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
    listener.setSoTimeout(10_000);
    return listener;
  }
}
