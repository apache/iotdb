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

package org.apache.iotdb.calc.execution.operator.process.function.partition;

import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PartitionCacheTest {

  private static Slice createLongSlice(long startValue, int count) {
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = startValue + i;
    }
    Column column = new LongColumn(count, Optional.empty(), values);
    return new Slice(
        0,
        count,
        new Column[] {column},
        Collections.singletonList(0),
        Collections.singletonList(0),
        Collections.singletonList(Type.INT64));
  }

  private static long[] resolve(PartitionCache cache, long... indices) {
    Column indexCol = new LongColumn(indices.length, Optional.empty(), indices);
    List<Column[]> chunks = cache.getPassThroughResult(indexCol);
    long[] result = new long[indices.length];
    int pos = 0;
    for (Column[] chunk : chunks) {
      Column col = chunk[0];
      for (int i = 0; i < col.getPositionCount(); i++) {
        result[pos++] = col.getLong(i);
      }
    }
    assertEquals(indices.length, pos);
    return result;
  }

  @Test
  public void testEvictBeforePartialAndFullPreservesOffsets() {
    PartitionCache cache = new PartitionCache();
    Slice s0 = createLongSlice(100, 3); // indices [0, 3) -> values 100, 101, 102
    Slice s1 = createLongSlice(200, 4); // indices [3, 7) -> values 200, 201, 202, 203
    Slice s2 = createLongSlice(300, 2); // indices [7, 9) -> values 300, 301

    cache.addSlice(s0);
    cache.addSlice(s1);
    cache.addSlice(s2);
    assertEquals(
        s0.getEstimatedSize() + s1.getEstimatedSize() + s2.getEstimatedSize(),
        cache.getEstimatedSize());

    // Watermark 2 is still inside s0 -> nothing evicted.
    cache.evictBefore(2);
    assertEquals(3, cache.getSlices().size());

    // Watermark 3 evicts s0 completely, keeps s1 and s2.
    cache.evictBefore(3);
    assertEquals(2, cache.getSlices().size());
    assertEquals(s1.getEstimatedSize() + s2.getEstimatedSize(), cache.getEstimatedSize());
    long[] resolved = resolve(cache, 3, 6, 7, 8);
    assertEquals(200L, resolved[0]);
    assertEquals(203L, resolved[1]);
    assertEquals(300L, resolved[2]);
    assertEquals(301L, resolved[3]);

    // Watermark 9 evicts all remaining slices.
    cache.evictBefore(9);
    assertTrue(cache.isEmpty());
    assertEquals(0, cache.getSlices().size());
    assertEquals(0L, cache.getEstimatedSize());

    // Adding a new slice after full eviction must continue offsets from 9, not 0.
    Slice s3 = createLongSlice(400, 3); // indices [9, 12) -> values 400, 401, 402
    cache.addSlice(s3);
    assertFalse(cache.isEmpty());
    assertEquals(s3.getEstimatedSize(), cache.getEstimatedSize());
    long[] afterEmpty = resolve(cache, 9, 10, 11);
    assertEquals(400L, afterEmpty[0]);
    assertEquals(401L, afterEmpty[1]);
    assertEquals(402L, afterEmpty[2]);

    // clear() resets partition-relative offsets back to 0 for the next partition.
    cache.clear();
    assertTrue(cache.isEmpty());
    assertEquals(0L, cache.getEstimatedSize());
    cache.addSlice(createLongSlice(500, 2));
    long[] nextPartition = resolve(cache, 0, 1);
    assertEquals(500L, nextPartition[0]);
    assertEquals(501L, nextPartition[1]);
  }

  @Test
  public void testEvictBeforeCompactsLargeSliceHistory() {
    PartitionCache cache = new PartitionCache();
    long sliceSize = createLongSlice(0, 10).getEstimatedSize();
    int totalSlices = 200;
    for (int i = 0; i < totalSlices; i++) {
      cache.addSlice(createLongSlice(i * 10L, 10));
      // Keep only the last 2 slices (20 rows) retained.
      long watermark = Math.max(0L, (i - 1) * 10L);
      cache.evictBefore(watermark);
      assertTrue(cache.getSlices().size() <= 2);
      assertTrue(cache.getEstimatedSize() <= 2 * sliceSize);
    }

    // Last two slices cover indices [1980, 2000).
    assertEquals(2, cache.getSlices().size());
    long[] resolved = resolve(cache, 1980, 1989, 1990, 1999);
    assertEquals(1980L, resolved[0]);
    assertEquals(1989L, resolved[1]);
    assertEquals(1990L, resolved[2]);
    assertEquals(1999L, resolved[3]);
  }
}
