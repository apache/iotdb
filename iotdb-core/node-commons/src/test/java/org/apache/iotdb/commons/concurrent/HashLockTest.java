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

package org.apache.iotdb.commons.concurrent;

import org.junit.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class HashLockTest {

  @Test
  public void testRejectsNonPositiveLockSize() {
    assertThrows(IllegalArgumentException.class, () -> new HashLock(0));
    assertThrows(IllegalArgumentException.class, () -> new HashLock(-1));
  }

  @Test
  public void testCustomLockSizeSeparatesKeys() throws Exception {
    HashLock lock = new HashLock(1024);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    lock.writeLock(0);
    try {
      // Keys 0 and 100 collide with the default size.
      Future<?> reader =
          executor.submit(
              () -> {
                lock.readLock(100);
                lock.readUnlock(100);
              });
      reader.get(10, TimeUnit.SECONDS);
    } finally {
      lock.writeUnlock(0);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }
}
