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

package org.apache.iotdb.db.pipe.processor.twostage.exchange.sender;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.thrift.transport.TTransportException;
import org.junit.Assert;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TwoStageAggregateSenderTest {

  @Test
  public void testCloseDefersClientCleanupUntilRequestFinishes() throws Exception {
    final TEndPoint endpoint = new TEndPoint("127.0.0.1", 1);
    final IoTDBSyncClient client = mock(IoTDBSyncClient.class);
    final TPipeTransferReq request = new TPipeTransferReq();
    final TPipeTransferResp response = new TPipeTransferResp();
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    when(client.pipeTransfer(request))
        .thenAnswer(
            invocation -> {
              entered.countDown();
              Assert.assertTrue(finish.await(10, TimeUnit.SECONDS));
              return response;
            });

    final AtomicReference<Map<Integer, TEndPoint>> endpoints =
        Whitebox.getInternalState(TwoStageAggregateSender.class, "DATANODE_ID_2_END_POINTS");
    final AtomicLong lastUpdate =
        Whitebox.getInternalState(
            TwoStageAggregateSender.class, "DATANODE_ID_2_END_POINTS_LAST_UPDATE_TIME");
    final Map<Integer, TEndPoint> previousEndpoints = endpoints.getAndSet(Map.of(1, endpoint));
    final long previousUpdate = lastUpdate.getAndSet(System.currentTimeMillis());

    final TwoStageAggregateSender sender = new TwoStageAggregateSender("testPipe", 1);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Whitebox.setInternalState(sender, "endPoints", (Object) new TEndPoint[] {endpoint});
      final Map<TEndPoint, IoTDBSyncClient> clients =
          Whitebox.getInternalState(sender, "endPointIoTDBSyncClientMap");
      clients.put(endpoint, client);

      final Future<TPipeTransferResp> inFlight = executor.submit(() -> sender.request(0, request));
      Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
      executor.submit(sender::close).get(5, TimeUnit.SECONDS);
      verify(client, never()).close();

      finish.countDown();
      Assert.assertSame(response, inFlight.get(5, TimeUnit.SECONDS));
      sender.close();
      verify(client).close();
      Assert.assertTrue(clients.isEmpty());
      Assert.assertEquals(
          TTransportException.NOT_OPEN,
          Assert.assertThrows(TTransportException.class, () -> sender.request(0, request))
              .getType());
    } finally {
      finish.countDown();
      executor.shutdownNow();
      try {
        Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        sender.close();
        endpoints.set(previousEndpoints);
        lastUpdate.set(previousUpdate);
      }
    }
  }

  @Test
  public void testSessionSetupFailureClosesUncachedClient() throws Exception {
    try (TwoStageAggregateSender sender = new TwoStageAggregateSender("testPipe", 1);
        ServerSocket listener = new ServerSocket()) {
      listener.bind(new InetSocketAddress("127.0.0.1", 0));
      listener.setSoTimeout(5_000);
      final TEndPoint endpoint = new TEndPoint("127.0.0.1", listener.getLocalPort());
      Assert.assertThrows(
          PipeException.class,
          () -> Whitebox.invokeMethod(sender, "constructIoTDBSyncClient", endpoint));
      try (Socket connection = listener.accept()) {
        connection.setSoTimeout(5_000);
        Assert.assertEquals(-1, connection.getInputStream().read());
      }
    }
  }
}
