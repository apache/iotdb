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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.variant;

import org.apache.tsfile.enums.TSDataType;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class TableVariantColumnCacheTest {

  @Test
  public void testFullSnapshotAndOutOfRangeMiss() {
    final TableVariantColumnCache cache =
        new TableVariantColumnCache(Arrays.asList(TSDataType.INT32, TSDataType.UNKNOWN));
    Assert.assertEquals(
        Arrays.asList(TSDataType.INT32, TSDataType.UNKNOWN),
        cache.getVarColumnType(Arrays.asList(0, 1)));
    // Columns beyond the cached snapshot are cache miss.
    Assert.assertEquals(Arrays.asList(null, null), cache.getVarColumnType(Arrays.asList(-1, 2)));
  }

  @Test
  public void testUpdateReplacesWholeArray() {
    final TableVariantColumnCache cache =
        new TableVariantColumnCache(Collections.singletonList(TSDataType.INT32));
    // 17 entries cross the object alignment boundary of the backing byte[], so the estimated
    // size delta is non-zero regardless of the object alignment of the JVM
    final List<TSDataType> grownTypes =
        new ArrayList<>(Collections.nCopies(17, TSDataType.UNKNOWN));
    grownTypes.set(0, TSDataType.INT32);
    grownTypes.set(1, TSDataType.DOUBLE);
    final int growDelta = cache.updateVarColumnType(grownTypes);
    Assert.assertTrue(growDelta > 0);
    final List<Integer> allIndices = new ArrayList<>(17);
    for (int i = 0; i < 17; i++) {
      allIndices.add(i);
    }
    Assert.assertEquals(grownTypes, cache.getVarColumnType(allIndices));

    final int shrinkDelta = cache.updateVarColumnType(Collections.singletonList(TSDataType.INT64));
    Assert.assertTrue(shrinkDelta < 0);
    Assert.assertEquals(
        Arrays.asList(TSDataType.INT64, null), cache.getVarColumnType(Arrays.asList(0, 1)));
  }
}
