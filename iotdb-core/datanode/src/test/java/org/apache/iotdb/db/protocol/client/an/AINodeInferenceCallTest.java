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

package org.apache.iotdb.db.protocol.client.an;

import org.apache.iotdb.commons.queryengine.plan.relational.function.ITableFunctionAINodeService.ForecastCancellation;
import org.apache.iotdb.rpc.TimeoutChangeableTransport;

import org.apache.thrift.TException;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AINodeInferenceCallTest {
  private static class TimedTransport extends TMemoryBuffer implements TimeoutChangeableTransport {
    int timeout = 1000;
    boolean open = true;

    TimedTransport() throws Exception {
      super(256);
    }

    @Override
    public void setTimeout(int value) {
      timeout = value;
    }

    @Override
    public int getTimeOut() {
      return timeout;
    }

    @Override
    public boolean isOpen() {
      return open;
    }

    @Override
    public void close() {
      open = false;
    }
  }

  @Test
  public void doesNotReplayFailedInference() throws Exception {
    TimedTransport transport = new TimedTransport();
    AtomicInteger calls = new AtomicInteger();
    try {
      AINodeClient.executeInferenceCall(
          () -> {
            calls.incrementAndGet();
            throw new TException("reply lost after execution");
          },
          transport,
          50,
          1000);
      fail("Expected transport failure");
    } catch (TException expected) {
      assertEquals(1, calls.get());
      assertFalse(transport.isOpen());
    }
  }

  @Test
  public void restoresPooledConnectionTimeoutAfterSuccess() throws Exception {
    TimedTransport transport = new TimedTransport();
    int result =
        AINodeClient.executeInferenceCall(
            () -> {
              assertEquals(50, transport.getTimeOut());
              return 7;
            },
            transport,
            50,
            1000);
    assertEquals(7, result);
    assertEquals(1000, transport.getTimeOut());
  }

  @Test
  public void cancellationDoesNotSendInference() throws Exception {
    TimedTransport transport = new TimedTransport();
    AtomicInteger calls = new AtomicInteger();
    Thread.currentThread().interrupt();
    try {
      AINodeClient.executeInferenceCall(() -> calls.incrementAndGet(), transport, 50, 1000);
      fail("Expected cancellation");
    } catch (TException expected) {
      assertEquals(0, calls.get());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void cancellationOnlyClosesTransportWhileItIsBorrowed() throws Exception {
    TimedTransport inFlight = new TimedTransport();
    ForecastCancellation running = new ForecastCancellation();
    assertTrue(running.register(inFlight::close));
    running.cancel();
    assertFalse(inFlight.isOpen());
    assertFalse(running.register(inFlight::close));

    TimedTransport reusable = new TimedTransport();
    ForecastCancellation completed = new ForecastCancellation();
    assertTrue(completed.register(reusable::close));
    completed.unregister();
    completed.cancel();
    assertTrue(reusable.isOpen());
  }
}
