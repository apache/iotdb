/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.tsfile.file.metadata.IDeviceID;

import java.util.concurrent.atomic.AtomicLongFieldUpdater;

public class PartitionLastFlushTime implements ILastFlushTime {

  private static final AtomicLongFieldUpdater<PartitionLastFlushTime> LAST_FLUSH_TIME_UPDATER =
      AtomicLongFieldUpdater.newUpdater(PartitionLastFlushTime.class, "lastFlushTime");

  // Updated atomically via LAST_FLUSH_TIME_UPDATER and read lock-free via getLastFlushTime() from
  // insert threads while async recovery may merge a larger max end time.
  private volatile long lastFlushTime;

  public PartitionLastFlushTime(long initLastFlushTime) {
    this.lastFlushTime = initLastFlushTime;
  }

  @Override
  public long getLastFlushTime(IDeviceID device) {
    return lastFlushTime;
  }

  @Override
  public void updateLastFlushTime(IDeviceID device, long time) {
    long current;
    do {
      current = lastFlushTime;
      if (time <= current) {
        return;
      }
    } while (!LAST_FLUSH_TIME_UPDATER.compareAndSet(this, current, time));
  }

  @Override
  public ILastFlushTime degradeLastFlushTime() {
    return this;
  }
}
