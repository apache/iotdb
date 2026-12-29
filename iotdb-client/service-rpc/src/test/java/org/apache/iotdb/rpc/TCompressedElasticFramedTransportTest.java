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

import org.apache.thrift.transport.TMemoryBuffer;
import org.apache.thrift.transport.TTransportException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TCompressedElasticFramedTransportTest {

  private static final int INITIAL_CAPACITY = 32;
  private static final int BUFFER_THRESHOLD = 256;
  private static final int MAX_FRAME_SIZE = 4096;

  private final AtomicLong usedMemory = new AtomicLong();
  private final AtomicLong memoryLimit = new AtomicLong(Long.MAX_VALUE);

  @Before
  public void setUp() {
    memoryLimit.set(Long.MAX_VALUE);
    AutoResizingBufferMemoryManager.setMemoryControl(
        new AutoResizingBufferMemoryControl() {
          @Override
          public boolean allocate(long sizeInBytes) {
            while (true) {
              long current = usedMemory.get();
              long next = current + sizeInBytes;
              if (next > memoryLimit.get()) {
                return false;
              }
              if (usedMemory.compareAndSet(current, next)) {
                return true;
              }
            }
          }

          @Override
          public void release(long sizeInBytes) {
            usedMemory.addAndGet(-sizeInBytes);
          }
        });
  }

  @After
  public void tearDown() {
    AutoResizingBufferMemoryManager.resetMemoryControl();
  }

  // The original constructor keeps its reuse policy: even a large frame leaves grown reusable
  // buffers in place until the existing shrink policy runs, and close releases their accounting.
  @Test
  public void testOriginalConstructorPreservesReusePolicy() throws Exception {
    try (TSnappyElasticFramedTransport transport =
        new TSnappyElasticFramedTransport(
            new TMemoryBuffer(0), INITIAL_CAPACITY, MAX_FRAME_SIZE, true)) {
      roundTrip(transport, randomBytes(1024));
      for (AutoResizingBuffer buffer : reusableBuffers(transport)) {
        assertTrue(buffer.array().length > BUFFER_THRESHOLD);
      }
    }
    assertEquals(0, usedMemory.get());
  }

  @Test
  public void testMemoryPressureReclaimsAllCompressedServerBuffers() throws Exception {
    AutoResizingBufferMemoryManager.setMemoryAllocateRetryIntervalInMs(1);
    try (AutoResizingBufferMemoryManager.ServerBufferPool pool =
            AutoResizingBufferMemoryManager.createServerBufferPool();
        TSnappyElasticFramedTransport transport =
            (TSnappyElasticFramedTransport)
                pool.wrapTransportFactory(
                        new TSnappyElasticFramedTransport.Factory(
                            INITIAL_CAPACITY, MAX_FRAME_SIZE, false))
                    .getTransport(new TMemoryBuffer(0))) {
      roundTrip(transport, randomBytes(1024));
      for (AutoResizingBuffer buffer : reusableBuffers(transport)) {
        assertTrue(buffer.array().length > INITIAL_CAPACITY);
      }
      transport.endServerRequest();

      memoryLimit.set(5L * INITIAL_CAPACITY);
      assertTrue(pool.reclaimIdleBuffers(INITIAL_CAPACITY) >= INITIAL_CAPACITY);
      try (AutoResizingBuffer allocation = new AutoResizingBuffer(INITIAL_CAPACITY)) {
        for (AutoResizingBuffer buffer : reusableBuffers(transport)) {
          assertEquals(INITIAL_CAPACITY, buffer.array().length);
        }
        assertEquals(5L * INITIAL_CAPACITY, usedMemory.get());
      }
    }
    assertEquals(0, usedMemory.get());
  }

  private void roundTrip(TSnappyElasticFramedTransport transport, byte[] payload)
      throws TTransportException {
    transport.write(payload);
    transport.flush();
    byte[] actual = new byte[payload.length];
    transport.readAll(actual, 0, actual.length);
    assertArrayEquals(payload, actual);
  }

  private byte[] randomBytes(int size) {
    byte[] payload = new byte[size];
    new Random(0).nextBytes(payload);
    return payload;
  }

  private AutoResizingBuffer[] reusableBuffers(TSnappyElasticFramedTransport transport)
      throws Exception {
    return new AutoResizingBuffer[] {
      reusableBuffer(transport.writeBuffer),
      reusableBuffer(transport.readBuffer),
      compressionBuffer(transport, "writeCompressBuffer"),
      compressionBuffer(transport, "readCompressBuffer")
    };
  }

  private AutoResizingBuffer compressionBuffer(
      TCompressedElasticFramedTransport transport, String name) throws Exception {
    Field field = TCompressedElasticFramedTransport.class.getDeclaredField(name);
    field.setAccessible(true);
    return reusableBuffer(field.get(transport));
  }

  private AutoResizingBuffer reusableBuffer(Object transport) throws Exception {
    Field field = transport.getClass().getDeclaredField("buf");
    field.setAccessible(true);
    return (AutoResizingBuffer) field.get(transport);
  }
}
