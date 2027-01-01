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

package org.apache.iotdb.commons.client.sync;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.ClientManager;
import org.apache.iotdb.commons.client.ClientPoolFactory;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.QueryTimeoutException;

import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TMessage;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.time.Duration;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MPPDataExchangeClientManagerTest {
  @Test
  public void reusedConnectionUsesEachBorrowersTimeout() throws Exception {
    MPPDataExchangeClientManager manager = new MPPDataExchangeClientManager();
    int configured = CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      TEndPoint endpoint =
          new TEndPoint(server.getInetAddress().getHostAddress(), server.getLocalPort());
      SyncDataNodeMPPDataExchangeServiceClient first;
      try (SyncDataNodeMPPDataExchangeServiceClient client = manager.borrowClient(endpoint)) {
        first = client;
        assertEquals(configured, client.getTimeout());
      }
      try (Socket peer = server.accept()) {
        try (SyncDataNodeMPPDataExchangeServiceClient shortQuery =
            manager.borrowClient(endpoint, System.currentTimeMillis() + 5_000)) {
          assertSame(first, shortQuery);
          assertTrue(shortQuery.getTimeout() > 0 && shortQuery.getTimeout() <= 5_000);
        }
        try (SyncDataNodeMPPDataExchangeServiceClient legacy = manager.borrowClient(endpoint)) {
          assertSame(first, legacy);
          assertEquals(configured, legacy.getTimeout());
        }
        try (SyncDataNodeMPPDataExchangeServiceClient longQuery =
            manager.borrowClient(endpoint, System.currentTimeMillis() + 20_000)) {
          assertSame(first, longQuery);
          assertTrue(longQuery.getTimeout() > 5_000 && longQuery.getTimeout() <= 20_000);
        }
        try (SyncDataNodeMPPDataExchangeServiceClient capped =
            manager.borrowClient(endpoint, System.currentTimeMillis() + 2L * configured)) {
          assertEquals(configured, capped.getTimeout());
        }
      }
    } finally {
      manager.close();
    }
  }

  @Test(timeout = 10_000)
  public void timeoutBorrowPreparesClientAndPreservesConfiguredSocketTimeout() throws Exception {
    MPPDataExchangeClientManager manager = new MPPDataExchangeClientManager();
    int configured = CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      TEndPoint endpoint =
          new TEndPoint(server.getInetAddress().getHostAddress(), server.getLocalPort());
      SyncDataNodeMPPDataExchangeServiceClient first;
      try (SyncDataNodeMPPDataExchangeServiceClient client =
          manager.borrowClientWithTimeout(endpoint, 1_000)) {
        first = client;
        assertNotNull(client.getInputProtocol());
        assertNotNull(client.getOutputProtocol());
        assertSame(client.getInputProtocol(), client.getOutputProtocol());
        assertTrue(client.getInputProtocol().getTransport().isOpen());
        assertEquals(configured, client.getTimeout());
      }
      try (Socket peer = server.accept()) {
        for (long maxWaitMs : new long[] {0, 100, 0}) {
          try (SyncDataNodeMPPDataExchangeServiceClient reused =
              manager.borrowClientWithTimeout(endpoint, maxWaitMs)) {
            assertSame(first, reused);
            assertEquals(configured, reused.getTimeout());
          }
        }
      }
    } finally {
      manager.close();
    }
  }

  @Test(timeout = 10_000)
  public void exhaustedPoolHonorsBothQueryAndPoolWaitLimits() throws Exception {
    MPPDataExchangeClientManager manager = new MPPDataExchangeClientManager();
    manager.getPool().setMaxTotalPerKey(1);
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      TEndPoint endpoint =
          new TEndPoint(server.getInetAddress().getHostAddress(), server.getLocalPort());
      try (SyncDataNodeMPPDataExchangeServiceClient held = manager.borrowClient(endpoint);
          Socket peer = server.accept()) {
        long start = System.nanoTime();
        long deadline = System.currentTimeMillis() + 150;
        assertThrows(ClientManagerException.class, () -> manager.borrowClient(endpoint, deadline));
        assertTrue(System.nanoTime() - start >= MILLISECONDS.toNanos(140));
        ClientManagerException expired =
            assertThrows(
                ClientManagerException.class,
                () -> manager.borrowClient(endpoint, System.currentTimeMillis() - 1));
        assertTrue(expired.getCause() instanceof QueryTimeoutException);
        manager.getPool().setMaxWait(Duration.ofMillis(30));
        assertThrows(
            ClientManagerException.class,
            () -> manager.borrowClient(endpoint, System.currentTimeMillis() + 20_000));
        assertEquals(1, manager.getPool().getNumActive());
      }
      assertEquals(1, manager.getPool().getNumIdle());
    } finally {
      manager.close();
    }
  }

  @Test
  public void legacyFactoryAndConstructorReturnConnectedClients() throws Exception {
    ThriftClientProperty property =
        new ThriftClientProperty.Builder().setConnectionTimeoutMs(5_000).build();
    ClientManager<TEndPoint, SyncDataNodeMPPDataExchangeServiceClient> manager =
        (ClientManager<TEndPoint, SyncDataNodeMPPDataExchangeServiceClient>)
            new IClientManager.Factory<TEndPoint, SyncDataNodeMPPDataExchangeServiceClient>()
                .createClientManager(
                    new ClientPoolFactory.SyncDataNodeMPPDataExchangeServiceClientPoolFactory());
    try (ServerSocket server = new ServerSocket(0, 3, InetAddress.getLoopbackAddress())) {
      TEndPoint endpoint =
          new TEndPoint(server.getInetAddress().getHostAddress(), server.getLocalPort());
      try (SyncDataNodeMPPDataExchangeServiceClient borrowed = manager.borrowClient(endpoint);
          Socket peer = server.accept()) {
        assertTrue(borrowed.getInputProtocol().getTransport().isOpen());
      }
      SyncDataNodeMPPDataExchangeServiceClient direct =
          new SyncDataNodeMPPDataExchangeServiceClient(property, endpoint, manager);
      try (Socket peer = server.accept()) {
        assertTrue(direct.getInputProtocol().getTransport().isOpen());
        assertEquals(5_000, direct.getTimeout());
      } finally {
        direct.invalidate();
      }
    } finally {
      manager.close();
    }
  }

  @Test
  public void brokenPipeOnSendClearsEndpointOnce() throws Exception {
    assertRpcFailure(true, new TException(new SocketException("Broken pipe")));
  }

  @Test
  public void timeoutOnReceiveOnlyInvalidatesBorrowedClient() throws Exception {
    assertRpcFailure(false, new TException(new SocketTimeoutException()));
  }

  private void assertRpcFailure(boolean failOnSend, TException failure) throws Exception {
    MPPDataExchangeClientManager manager = mock(MPPDataExchangeClientManager.class);
    ThriftClientProperty property = mock(ThriftClientProperty.class);
    when(property.getConnectionTimeoutMs()).thenReturn(5000);
    when(property.getProtocolFactory())
        .thenReturn(
            transport ->
                new TBinaryProtocol(transport) {
                  @Override
                  public void writeMessageBegin(TMessage message) throws TException {
                    if (failOnSend) {
                      throw failure;
                    }
                    super.writeMessageBegin(message);
                  }

                  @Override
                  public TMessage readMessageBegin() throws TException {
                    throw failure;
                  }
                });
    var factory = new SyncDataNodeMPPDataExchangeServiceClient.Factory(manager, property);
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      TEndPoint endpoint =
          new TEndPoint(server.getInetAddress().getHostAddress(), server.getLocalPort());
      var pooled = factory.makeObject(endpoint);
      var client = pooled.getObject();
      try (client) {
        client.prepare(Long.MAX_VALUE);
        try (Socket peer = server.accept()) {
          TException rpc = assertThrows(TException.class, () -> client.getDataBlock(null));
          assertTrue(rpc.getMessage().contains("getDataBlock"));
          assertSame(failure, rpc.getCause());
          assertFalse(client.getInputProtocol().getTransport().isOpen());
          assertFalse(factory.validateObject(endpoint, pooled));
          verify(manager, failOnSend ? times(1) : never()).clear(endpoint);
        }
      }
      verify(manager).returnClient(endpoint, client);
    }
  }

  @Test
  public void localCloseFailureDoesNotInvalidateConnection() throws Exception {
    MPPDataExchangeClientManager manager = mock(MPPDataExchangeClientManager.class);
    var factory =
        new SyncDataNodeMPPDataExchangeServiceClient.Factory(
            manager, new ThriftClientProperty.Builder().build());
    TEndPoint endpoint = new TEndPoint("127.0.0.1", 10740);
    var pooled = factory.makeObject(endpoint);
    var client = pooled.getObject();
    IllegalStateException failure = new IllegalStateException();
    doThrow(failure).when(manager).returnClient(endpoint, client);
    assertSame(failure, assertThrows(IllegalStateException.class, client::close));
    assertTrue(factory.validateObject(endpoint, pooled));
    verify(manager, never()).clear(endpoint);
  }

  @Test
  public void onlyPeerFailuresClearOtherConnectionsEvenOnInterruptedWorker() throws Exception {
    TEndPoint endpoint = new TEndPoint("127.0.0.1", 10740);
    MPPDataExchangeClientManager manager = mock(MPPDataExchangeClientManager.class);
    SyncDataNodeMPPDataExchangeServiceClient client =
        new SyncDataNodeMPPDataExchangeServiceClient(
            new ThriftClientProperty.Builder().setPrintLogWhenEncounterException(false).build(),
            endpoint,
            manager,
            false);
    ThriftClient.resolveException(new TException(new ClosedByInterruptException()), client);
    verify(manager, never()).clear(endpoint);
    Thread.currentThread().interrupt();
    try {
      ThriftClient.resolveException(new TException(new SocketException("Broken pipe")), client);
      verify(manager).clear(endpoint);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void connectUsesRemainingBudgetAndClosesFailedSocket() throws Exception {
    SyncDataNodeMPPDataExchangeServiceClient client =
        new SyncDataNodeMPPDataExchangeServiceClient(
            new ThriftClientProperty.Builder().setConnectionTimeoutMs(60_000).build(),
            new TEndPoint("127.0.0.1", 10740),
            null,
            false);
    Socket socket = mock(Socket.class);
    doThrow(new SocketTimeoutException()).when(socket).connect(any(SocketAddress.class), anyInt());
    long deadline = System.currentTimeMillis() - 3_200 + 4_000;
    assertThrows(SocketTimeoutException.class, () -> client.connect(socket, deadline));
    ArgumentCaptor<Integer> timeout = ArgumentCaptor.forClass(Integer.class);
    verify(socket).connect(any(SocketAddress.class), timeout.capture());
    assertTrue(timeout.getValue() > 0 && timeout.getValue() <= 800);
    verify(socket).close();

    Socket expired = mock(Socket.class);
    IOException closeFailure = new IOException("failed to close");
    doThrow(closeFailure).when(expired).close();
    QueryTimeoutException timeoutFailure =
        assertThrows(
            QueryTimeoutException.class,
            () -> client.connect(expired, System.currentTimeMillis() - 1));
    assertArrayEquals(new Throwable[] {closeFailure}, timeoutFailure.getSuppressed());
    verify(expired, never()).connect(any(SocketAddress.class), anyInt());
    verify(expired).close();

    SyncDataNodeMPPDataExchangeServiceClient unlimited =
        new SyncDataNodeMPPDataExchangeServiceClient(
            new ThriftClientProperty.Builder().setConnectionTimeoutMs(-1).build(),
            new TEndPoint("127.0.0.1", 10740),
            null,
            false);
    Socket failed = mock(Socket.class);
    AssertionError connectFailure = new AssertionError("connect failed");
    doThrow(connectFailure).when(failed).connect(any(SocketAddress.class), eq(0));
    doThrow(closeFailure).when(failed).close();
    assertSame(
        connectFailure,
        assertThrows(AssertionError.class, () -> unlimited.connect(failed, Long.MAX_VALUE)));
    assertArrayEquals(new Throwable[] {closeFailure}, connectFailure.getSuppressed());
  }
}
