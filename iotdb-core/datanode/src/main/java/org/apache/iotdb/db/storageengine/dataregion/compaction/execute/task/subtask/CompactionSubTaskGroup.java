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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.subtask;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;

/**
 * Tracks compaction subtasks that have actually started so cleanup can cancel them and wait for
 * their execution to finish before shared resources are closed.
 */
public final class CompactionSubTaskGroup {
  private final Object lock = new Object();
  private boolean aborting;
  private int activeCount;

  public Callable<Void> wrap(Callable<Void> task) {
    return () -> {
      synchronized (lock) {
        if (aborting) {
          return null;
        }
        activeCount++;
      }
      try {
        return task.call();
      } finally {
        synchronized (lock) {
          activeCount--;
          if (activeCount == 0) {
            lock.notifyAll();
          }
        }
      }
    };
  }

  public void abortAndAwait(List<? extends Future<?>> futures) {
    synchronized (lock) {
      aborting = true;
    }
    for (Future<?> future : futures) {
      future.cancel(true);
    }
    awaitAllFinished();
  }

  private void awaitAllFinished() {
    boolean interrupted = false;
    synchronized (lock) {
      while (activeCount > 0) {
        try {
          lock.wait();
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
