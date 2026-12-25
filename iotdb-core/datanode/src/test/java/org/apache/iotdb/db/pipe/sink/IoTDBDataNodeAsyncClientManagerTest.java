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

package org.apache.iotdb.db.pipe.sink;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.async.AsyncPipeDataTransferServiceClient;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeSyncClientManager;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import javax.net.ssl.SSLContext;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.BiConsumer;

public class IoTDBDataNodeAsyncClientManagerTest {

  private static final List<String> WILDCARD_ADDRESSES =
      Arrays.asList("0.0.0.0", "::", "[::]", "0:0:0:0:0:0:0:0", "0::0");

  @Test
  public void testAsyncBorrowDoesNotUseLeaderFromAnotherReceiver() throws Exception {
    final TEndPoint firstReceiver = new TEndPoint("127.0.0.1", 10667);
    final TEndPoint secondReceiver = new TEndPoint("127.0.0.1", 11667);
    final TEndPoint firstLeader = new TEndPoint("127.0.0.1", 10668);
    final IoTDBDataNodeAsyncClientManager firstManager =
        createAsyncManager(new ArrayList<>(Collections.singletonList(firstReceiver)));
    final IoTDBDataNodeAsyncClientManager secondManager =
        createAsyncManager(new ArrayList<>(Collections.singletonList(secondReceiver)));

    final IClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clients =
        Mockito.mock(IClientManager.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    Mockito.when(clients.borrowClient(Mockito.any())).thenReturn(client);
    Mockito.when(client.isHandshakeFinished()).thenReturn(true);
    Mockito.when(client.isBorrowed()).thenReturn(true);
    Mockito.when(client.getBorrowId()).thenReturn(1L);
    final Field clientManagerField =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("endPoint2Client");
    clientManagerField.setAccessible(true);
    clientManagerField.set(secondManager, clients);

    try {
      firstManager.updateLeaderCache("root.test.shared", firstLeader);
      Assert.assertSame(client, secondManager.borrowClient("root.test.shared"));
      Mockito.verify(clients).borrowClient(secondReceiver);
      Mockito.verify(clients, Mockito.never()).borrowClient(firstLeader);
    } finally {
      firstManager.close();
      secondManager.close();
    }
  }

  @Test
  public void testAsyncClientPoolBorrowTimeoutPreservesEndPoint() throws Exception {
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 12667);
    final IoTDBDataNodeAsyncClientManager manager =
        createAsyncManager(new ArrayList<>(Collections.singletonList(endPoint)));
    final IClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clients =
        Mockito.mock(IClientManager.class);
    final ClientManagerException borrowException =
        new ClientManagerException(new NoSuchElementException("borrow timed out"));
    Mockito.when(clients.borrowClient(endPoint)).thenThrow(borrowException);
    final Field clientManagerField =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("endPoint2Client");
    clientManagerField.setAccessible(true);
    clientManagerField.set(manager, clients);

    try {
      final IoTDBDataNodeAsyncClientManager.ClientPoolBorrowException exception =
          Assert.assertThrows(
              IoTDBDataNodeAsyncClientManager.ClientPoolBorrowException.class,
              () -> manager.borrowClient());

      Assert.assertSame(endPoint, exception.getEndPoint());
      Assert.assertSame(borrowException, exception.getCause());
    } finally {
      manager.close();
    }
  }

  @Test
  public void testAbortTransfersCancelsBorrowedAsyncClient() throws Exception {
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 11668);
    final IoTDBDataNodeAsyncClientManager manager =
        createAsyncManager(new ArrayList<>(Collections.singletonList(endPoint)));
    final IClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clients =
        Mockito.mock(IClientManager.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final Field clientManagerField =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("endPoint2Client");
    clientManagerField.setAccessible(true);
    clientManagerField.set(manager, clients);
    Mockito.when(clients.borrowClient(endPoint)).thenReturn(client);
    Mockito.when(client.isHandshakeFinished()).thenReturn(true);
    Mockito.when(client.isBorrowed()).thenReturn(true);
    Mockito.when(client.getBorrowId()).thenReturn(17L);

    try {
      Assert.assertSame(client, manager.borrowClient());

      manager.abortTransfers();
      manager.abortTransfers();

      Mockito.verify(client).cancelBorrow(17L);
      Assert.assertThrows(PipeConnectionException.class, manager::borrowClient);
      Mockito.verify(clients).borrowClient(endPoint);
    } finally {
      manager.close();
    }
  }

  @Test
  public void testBorrowReleaseRemovesOnlyMatchingBorrowFromTracking() throws Exception {
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 11669);
    final IoTDBDataNodeAsyncClientManager manager =
        createAsyncManager(new ArrayList<>(Collections.singletonList(endPoint)));
    final IClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clients =
        Mockito.mock(IClientManager.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final Field clientManagerField =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("endPoint2Client");
    clientManagerField.setAccessible(true);
    clientManagerField.set(manager, clients);
    final Field borrowedClientsField =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("borrowedClient2BorrowId");
    borrowedClientsField.setAccessible(true);
    @SuppressWarnings("unchecked")
    final Map<AsyncPipeDataTransferServiceClient, Long> borrowedClients =
        (Map<AsyncPipeDataTransferServiceClient, Long>) borrowedClientsField.get(manager);
    final ArgumentCaptor<BiConsumer<AsyncPipeDataTransferServiceClient, Long>> listener =
        ArgumentCaptor.forClass(BiConsumer.class);
    Mockito.when(clients.borrowClient(endPoint)).thenReturn(client);
    Mockito.when(client.isHandshakeFinished()).thenReturn(true);
    Mockito.when(client.isBorrowed()).thenReturn(true);
    Mockito.when(client.getBorrowId()).thenReturn(17L);

    try {
      Assert.assertSame(client, manager.borrowClient());
      Mockito.verify(client).setBorrowReleaseListener(listener.capture());
      Assert.assertEquals(1, borrowedClients.size());

      borrowedClients.put(client, 18L);
      listener.getValue().accept(client, 17L);

      Assert.assertEquals(Long.valueOf(18L), borrowedClients.get(client));

      listener.getValue().accept(client, 18L);

      Assert.assertTrue(borrowedClients.isEmpty());
    } finally {
      manager.close();
    }
  }

  @Test
  public void testLeaderCacheIsScopedToConfiguredReceiverEndPoints() {
    final TEndPoint firstReceiver = new TEndPoint("127.0.0.1", 12667);
    final TEndPoint secondReceiver = new TEndPoint("127.0.0.1", 12668);
    final TEndPoint otherReceiver = new TEndPoint("::1", 13667);
    final TEndPoint firstLeader = new TEndPoint("127.0.0.1", 12669);
    final TEndPoint otherLeader = new TEndPoint("::1", 13668);
    final String device = "root.test.scoped";
    final IoTDBDataNodeAsyncClientManager asyncManager =
        createAsyncManager(new ArrayList<>(Arrays.asList(firstReceiver, secondReceiver)));
    final TestIoTDBDataNodeSyncClientManager sameReceiverManager =
        new TestIoTDBDataNodeSyncClientManager(
            new ArrayList<>(Arrays.asList(secondReceiver, firstReceiver, firstReceiver)));
    final TestIoTDBDataNodeSyncClientManager otherManager =
        new TestIoTDBDataNodeSyncClientManager(
            new ArrayList<>(Collections.singletonList(otherReceiver)));

    try {
      asyncManager.updateLeaderCache(device, firstLeader);
      Assert.assertEquals(firstLeader, asyncManager.getLeaderEndPoint(device));
      Assert.assertEquals(firstLeader, sameReceiverManager.getLeaderEndPoint(device));
      Assert.assertNull(otherManager.getLeaderEndPoint(device));

      otherManager.updateLeaderCache(device, otherLeader);
      Assert.assertEquals(otherLeader, otherManager.getLeaderEndPoint(device));
      Assert.assertEquals(firstLeader, asyncManager.getLeaderEndPoint(device));
      Assert.assertEquals(firstLeader, sameReceiverManager.getLeaderEndPoint(device));
    } finally {
      asyncManager.close();
      sameReceiverManager.close();
      otherManager.close();
    }
  }

  @Test
  public void testReceiverAttributesShouldDifferentiateSkipIfNoPrivileges() throws Exception {
    final IoTDBDataNodeAsyncClientManager managerWithSkipIf =
        new IoTDBDataNodeAsyncClientManager(
            Collections.singletonList(new TEndPoint("127.0.0.1", 6667)),
            false,
            "round-robin",
            new UserEntity(1L, "user", "cli-host"),
            "password",
            true,
            "sync",
            true,
            true,
            false,
            true);
    final IoTDBDataNodeAsyncClientManager managerWithoutSkipIf =
        new IoTDBDataNodeAsyncClientManager(
            Collections.singletonList(new TEndPoint("127.0.0.1", 6667)),
            false,
            "round-robin",
            new UserEntity(1L, "user", "cli-host"),
            "password",
            true,
            "sync",
            true,
            true,
            false,
            false);

    try {
      Assert.assertNotEquals(
          getReceiverAttributes(managerWithSkipIf), getReceiverAttributes(managerWithoutSkipIf));
      Assert.assertNotSame(
          getEndPoint2Client(managerWithSkipIf), getEndPoint2Client(managerWithoutSkipIf));
    } finally {
      managerWithSkipIf.close();
      managerWithoutSkipIf.close();
    }
  }

  @Test
  public void testClientResourcesShouldDifferentiateSslConfigurations() throws Exception {
    final List<TEndPoint> endPoints = Collections.singletonList(new TEndPoint("127.0.0.1", 6667));
    final IoTDBDataNodeAsyncClientManager firstManager =
        createAsyncManager(endPoints, null, "ssl-config-first");
    final IoTDBDataNodeAsyncClientManager secondManager =
        createAsyncManager(endPoints, null, "ssl-config-second");

    try {
      Assert.assertNotEquals(
          getReceiverAttributes(firstManager), getReceiverAttributes(secondManager));
      Assert.assertNotSame(getEndPoint2Client(firstManager), getEndPoint2Client(secondManager));
    } finally {
      firstManager.close();
      secondManager.close();
    }
  }

  @Test
  public void testClientResourcesShouldDifferentiateEndPoints() throws Exception {
    final IoTDBDataNodeAsyncClientManager firstManager =
        new IoTDBDataNodeAsyncClientManager(
            Collections.singletonList(new TEndPoint("127.0.0.1", 6667)),
            false,
            "round-robin",
            new UserEntity(1L, "user", "cli-host"),
            "password",
            true,
            "sync",
            true,
            true,
            true,
            true);
    final IoTDBDataNodeAsyncClientManager secondManager =
        new IoTDBDataNodeAsyncClientManager(
            Collections.singletonList(new TEndPoint("127.0.0.2", 6667)),
            false,
            "round-robin",
            new UserEntity(1L, "user", "cli-host"),
            "password",
            true,
            "sync",
            true,
            true,
            true,
            true);

    try {
      Assert.assertEquals(
          getReceiverAttributes(firstManager), getReceiverAttributes(secondManager));
      Assert.assertNotEquals(
          getClientResourceKey(firstManager), getClientResourceKey(secondManager));
      Assert.assertNotSame(getEndPoint2Client(firstManager), getEndPoint2Client(secondManager));
      Assert.assertNotSame(getExecutor(firstManager), getExecutor(secondManager));
    } finally {
      firstManager.close();
      secondManager.close();
    }
  }

  @Test
  public void testRequestTypeCounterIsSharedWithClientPool() throws Exception {
    final List<TEndPoint> endPoints = Collections.singletonList(new TEndPoint("127.0.0.1", 6667));
    final IoTDBDataNodeAsyncClientManager firstManager = createAsyncManager(endPoints);
    final IoTDBDataNodeAsyncClientManager secondManager = createAsyncManager(endPoints);

    try {
      final Field counterField =
          IoTDBDataNodeAsyncClientManager.class.getDeclaredField("inFlightRequestTypeCounter");
      counterField.setAccessible(true);
      Assert.assertSame(counterField.get(firstManager), counterField.get(secondManager));
    } finally {
      firstManager.close();
      secondManager.close();
    }
  }

  @Test
  public void testAsyncManagerShouldIgnoreWildcardAndAcceptIPv6LeaderEndPoints() {
    final TEndPoint originalEndPoint = new TEndPoint("127.0.0.1", 6667);
    final List<TEndPoint> endPoints = new ArrayList<>(Collections.singletonList(originalEndPoint));
    final IoTDBDataNodeAsyncClientManager manager = createAsyncManager(endPoints);

    try {
      for (int i = 0; i < WILDCARD_ADDRESSES.size(); i++) {
        final String deviceId = "async-wildcard-device-" + i;
        manager.updateLeaderCache(deviceId, new TEndPoint(WILDCARD_ADDRESSES.get(i), 6667 + i));

        Assert.assertEquals(Collections.singletonList(originalEndPoint), endPoints);
        Assert.assertNull(manager.getLeaderEndPoint(deviceId));
      }

      final String ipv6DeviceId = "async-ipv6-device";
      final TEndPoint ipv6EndPoint = new TEndPoint("::1", 6677);
      manager.updateLeaderCache(ipv6DeviceId, ipv6EndPoint);

      Assert.assertEquals(Arrays.asList(originalEndPoint, ipv6EndPoint), endPoints);
      Assert.assertEquals(ipv6EndPoint, manager.getLeaderEndPoint(ipv6DeviceId));
    } finally {
      manager.close();
    }
  }

  @Test
  public void testSyncManagerShouldIgnoreWildcardAndAcceptIPv6LeaderEndPoints() {
    final TEndPoint originalEndPoint = new TEndPoint("127.0.0.1", 6667);
    final List<TEndPoint> endPoints = new ArrayList<>(Collections.singletonList(originalEndPoint));
    final TestIoTDBDataNodeSyncClientManager manager =
        new TestIoTDBDataNodeSyncClientManager(endPoints);

    try {
      for (int i = 0; i < WILDCARD_ADDRESSES.size(); i++) {
        final String deviceId = "sync-wildcard-device-" + i;
        manager.updateLeaderCache(deviceId, new TEndPoint(WILDCARD_ADDRESSES.get(i), 6667 + i));

        Assert.assertEquals(Collections.singletonList(originalEndPoint), endPoints);
        Assert.assertEquals(0, manager.getReconstructionCount());
        Assert.assertNull(manager.getLeaderEndPoint(deviceId));
      }

      final String ipv6DeviceId = "sync-ipv6-device";
      final TEndPoint ipv6EndPoint = new TEndPoint("::1", 6677);
      manager.updateLeaderCache(ipv6DeviceId, ipv6EndPoint);

      Assert.assertEquals(Arrays.asList(originalEndPoint, ipv6EndPoint), endPoints);
      Assert.assertEquals(1, manager.getReconstructionCount());
      Assert.assertEquals(ipv6EndPoint, manager.getLeaderEndPoint(ipv6DeviceId));
    } finally {
      manager.close();
    }
  }

  private static IoTDBDataNodeAsyncClientManager createAsyncManager(
      final List<TEndPoint> endPoints) {
    return createAsyncManager(endPoints, null, "plain");
  }

  private static IoTDBDataNodeAsyncClientManager createAsyncManager(
      final List<TEndPoint> endPoints, final SSLContext sslContext, final String sslResourceKey) {
    return new IoTDBDataNodeAsyncClientManager(
        endPoints,
        true,
        "round-robin",
        new UserEntity(1L, "user", "cli-host"),
        "password",
        true,
        "sync",
        true,
        true,
        false,
        true,
        sslContext,
        sslResourceKey);
  }

  private static String getReceiverAttributes(final IoTDBDataNodeAsyncClientManager manager)
      throws Exception {
    final Field field =
        IoTDBDataNodeAsyncClientManager.class.getDeclaredField("receiverAttributes");
    field.setAccessible(true);
    return (String) field.get(manager);
  }

  private static String getClientResourceKey(final IoTDBDataNodeAsyncClientManager manager)
      throws Exception {
    final Field field = IoTDBDataNodeAsyncClientManager.class.getDeclaredField("clientResourceKey");
    field.setAccessible(true);
    return (String) field.get(manager);
  }

  private static Object getEndPoint2Client(final IoTDBDataNodeAsyncClientManager manager)
      throws Exception {
    final Field field = IoTDBDataNodeAsyncClientManager.class.getDeclaredField("endPoint2Client");
    field.setAccessible(true);
    return field.get(manager);
  }

  private static ExecutorService getExecutor(final IoTDBDataNodeAsyncClientManager manager)
      throws Exception {
    final Field field = IoTDBDataNodeAsyncClientManager.class.getDeclaredField("executor");
    field.setAccessible(true);
    return (ExecutorService) field.get(manager);
  }

  private static class TestIoTDBDataNodeSyncClientManager extends IoTDBDataNodeSyncClientManager {

    private int reconstructionCount;

    private TestIoTDBDataNodeSyncClientManager(final List<TEndPoint> endPoints) {
      super(
          endPoints,
          false,
          null,
          null,
          null,
          null,
          true,
          "round-robin",
          new UserEntity(1L, "user", "cli-host"),
          "password",
          true,
          "sync",
          true,
          true,
          true);
    }

    @Override
    protected void reconstructClient(final TEndPoint endPoint) {
      reconstructionCount++;
    }

    private int getReconstructionCount() {
      return reconstructionCount;
    }
  }
}
