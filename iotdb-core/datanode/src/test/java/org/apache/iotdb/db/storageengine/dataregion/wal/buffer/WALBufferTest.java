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
package org.apache.iotdb.db.storageengine.dataregion.wal.buffer;

import org.apache.iotdb.db.utils.EnvironmentUtils;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class WALBufferTest extends WALBufferCommonTest {
  @Before
  public void setUp() throws Exception {
    EnvironmentUtils.cleanDir(logDirectory);
    super.setUp();
  }

  @After
  public void tearDown() throws Exception {
    super.tearDown();
    EnvironmentUtils.cleanDir(logDirectory);
  }

  /**
   * Check both counters after concurrent additions and again after concurrent removals so lost
   * increments and decrements cannot cancel each other out.
   */
  @Test
  public void testConcurrentDiskUsageAndFileNumUpdates() throws Exception {
    WALBuffer buffer = (WALBuffer) walBuffer;
    long initialDiskUsage = buffer.getDiskUsage();
    long initialFileNum = buffer.getFileNum();
    int threadCount = 8;
    int updatesPerThread = 20_000;
    long expectedUpdates = (long) threadCount * updatesPerThread;

    try {
      updateCountersConcurrently(buffer, threadCount, updatesPerThread, true);
      assertEquals(initialDiskUsage + expectedUpdates, buffer.getDiskUsage());
      assertEquals(initialFileNum + expectedUpdates, buffer.getFileNum());

      updateCountersConcurrently(buffer, threadCount, updatesPerThread, false);
      assertEquals(initialDiskUsage, buffer.getDiskUsage());
      assertEquals(initialFileNum, buffer.getFileNum());
    } finally {
      long diskUsageDelta = buffer.getDiskUsage() - initialDiskUsage;
      if (diskUsageDelta > 0) {
        buffer.subtractDiskUsage(diskUsageDelta);
      } else if (diskUsageDelta < 0) {
        buffer.addDiskUsage(-diskUsageDelta);
      }
      long fileNumDelta = buffer.getFileNum() - initialFileNum;
      if (fileNumDelta > 0) {
        buffer.subtractFileNum(fileNumDelta);
      } else if (fileNumDelta < 0) {
        buffer.addFileNum(-fileNumDelta);
      }
    }
  }

  private static void updateCountersConcurrently(
      WALBuffer buffer, int threadCount, int updatesPerThread, boolean add) throws Exception {
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    List<Future<?>> futures = new ArrayList<>(threadCount);
    try {
      for (int i = 0; i < threadCount; i++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int update = 0; update < updatesPerThread; update++) {
                    if (add) {
                      buffer.addDiskUsage(1);
                      buffer.addFileNum(1);
                    } else {
                      buffer.subtractDiskUsage(1);
                      buffer.subtractFileNum(1);
                    }
                  }
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      start.countDown();
      executor.shutdownNow();
      assertTrue(
          "Counter update workers should terminate",
          executor.awaitTermination(30, TimeUnit.SECONDS));
    }
  }
}
