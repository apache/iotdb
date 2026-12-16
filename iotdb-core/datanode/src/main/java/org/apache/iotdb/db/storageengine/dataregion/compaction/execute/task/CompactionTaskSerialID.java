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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task;

import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Identifies a compaction task by both its per-DataRegion enqueue sequence and its DataNode-wide
 * unique sequence.
 *
 * <p>The region sequence is compared first so tasks from different DataRegions are interleaved by
 * their local enqueue order. The global sequence breaks ties deterministically without changing
 * that fairness ordering. Both sequences are stored as 32-bit unsigned integers.
 */
public record CompactionTaskSerialID(int regionSerialId, int globalSerialId)
    implements Comparable<CompactionTaskSerialID> {

  /** Placeholder used by recovery tasks, which are not enqueued for scheduling. */
  public static final CompactionTaskSerialID ZERO = new CompactionTaskSerialID(0, 0);

  /** DataNode-wide sequence for deterministic tie-breaking across regions. */
  private static final AtomicInteger NEXT_GLOBAL_SERIAL_ID = new AtomicInteger(0);

  /** Allocates the next serial ID for a task belonging to the given DataRegion. */
  public static CompactionTaskSerialID next(TsFileManager tsFileManager) {
    int regionSerialId = tsFileManager.getNextCompactionTaskSerialId();
    int globalSerialId = NEXT_GLOBAL_SERIAL_ID.getAndIncrement();
    return new CompactionTaskSerialID(regionSerialId, globalSerialId);
  }

  /**
   * Creates an ID from a packed long value. The high 32 bits contain the global sequence and the
   * low 32 bits contain the region sequence.
   */
  public static CompactionTaskSerialID fromPacked(long packedSerialId) {
    return new CompactionTaskSerialID(
        (int) packedSerialId, (int) (packedSerialId >>> Integer.SIZE));
  }

  @Override
  public int compareTo(CompactionTaskSerialID other) {
    int regionComparison = Integer.compareUnsigned(regionSerialId, other.regionSerialId);
    return regionComparison != 0
        ? regionComparison
        : Integer.compareUnsigned(globalSerialId, other.globalSerialId);
  }
}
