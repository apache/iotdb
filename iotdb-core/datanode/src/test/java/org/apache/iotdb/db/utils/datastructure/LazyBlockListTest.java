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

package org.apache.iotdb.db.utils.datastructure;

import org.apache.tsfile.utils.RamUsageEstimator;
import org.junit.Assert;
import org.junit.Test;

public class LazyBlockListTest {

  @Test
  public void testNullSlotsStayImplicit() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 0);
    for (int block = 0; block < 100; block++) {
      container.add(null);
    }

    Assert.assertEquals(100, container.size());
    Assert.assertEquals(0, container.materializedLength());
    Assert.assertEquals(LazyBlockList.instanceRamCost(), container.ramCost());
    Assert.assertTrue(container.isAllNull());
    Assert.assertTrue(container.hasNulls());
    Assert.assertFalse(container.isDense());
    Assert.assertEquals(0, container.nonNullBlockCount());
    for (int block = 0; block < 100; block++) {
      Assert.assertNull(container.get(block));
    }
  }

  @Test
  public void testAllNullColumnKeepsNoArray() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 0);
    for (int block = 0; block < 100; block++) {
      container.add(null);
    }

    Assert.assertEquals(100, container.size());
    Assert.assertEquals(0, container.materializedLength());
    Assert.assertEquals(LazyBlockList.instanceRamCost(), container.ramCost());
    // The range is enforced even without a stored slot.
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> container.get(-1));
    Assert.assertThrows(IndexOutOfBoundsException.class, () -> container.get(100));
  }

  @Test
  public void testArrayIsReleasedWhenTheColumnBecomesAllNullAgain() {
    LazyBlockList<Object> container = new LazyBlockList(10, 0);
    container.set(3, "value");
    Assert.assertTrue(container.ramCost() > LazyBlockList.instanceRamCost());

    Assert.assertEquals("value", container.set(3, null));
    // All null again, so the array is dropped.
    Assert.assertEquals(LazyBlockList.instanceRamCost(), container.ramCost());
    Assert.assertEquals(0, container.materializedLength());
    Assert.assertNull(container.get(3));
  }

  @Test
  public void testLeadingNullBlocksAreNotAllocated() {
    // Leading null blocks stay implicit; only the written block allocates.
    LazyBlockList<Object> container = new LazyBlockList(1_000, 0);
    container.set(999, "tail");

    Assert.assertEquals(999, container.firstStoredBlock());
    Assert.assertEquals(1, container.materializedLength());
    Assert.assertEquals(
        LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(1),
        container.ramCost());
    Assert.assertFalse(container.isAllNull());
    Assert.assertEquals(1, container.nonNullBlockCount());
    Assert.assertTrue(container.hasNulls());
    Assert.assertEquals("tail", container.get(999));
    for (int block = 0; block < 999; block++) {
      Assert.assertNull(container.get(block));
    }
  }

  @Test
  public void testWriteBeforeStoredRangeRebasesThePrefix() {
    LazyBlockList<Object> container = new LazyBlockList(10, 0);
    container.set(8, "late");
    container.set(2, "early");

    Assert.assertEquals(2, container.firstStoredBlock());
    Assert.assertEquals("early", container.get(2));
    Assert.assertEquals("late", container.get(8));
    Assert.assertNull(container.get(0));
    Assert.assertNull(container.get(9));
    Assert.assertEquals(
        LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(7),
        container.ramCost());
  }

  @Test
  public void testAppendingNullAfterStoredSlotsDoesNotAllocate() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 0);
    container.add("value");
    long allocated = container.ramCost();
    for (int block = 0; block < 100; block++) {
      container.add(null);
    }

    Assert.assertEquals(101, container.size());
    Assert.assertEquals(allocated, container.ramCost());
    Assert.assertEquals("value", container.get(0));
    Assert.assertNull(container.get(100));
  }

  @Test
  public void testPreallocationAppliesToTheFirstWriteOnly() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 16);

    // Nothing is reserved before the first write.
    Assert.assertEquals(0, container.size());
    Assert.assertEquals(0, container.materializedLength());
    Assert.assertEquals(LazyBlockList.instanceRamCost(), container.ramCost());

    // The first write reserves the configured capacity.
    container.add("v0");
    Assert.assertEquals(1, container.size());
    Assert.assertEquals(16, container.materializedLength());
    Assert.assertEquals(
        LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(16),
        container.ramCost());

    // Later growth ignores the configured capacity.
    long oneBlock = container.ramCost();
    container.add("v1");
    Assert.assertEquals(oneBlock, container.ramCost());
  }

  @Test
  public void testCopyStructureKeepsPrefixAndCapacityWithoutValues() {
    LazyBlockList<Object> container = new LazyBlockList(3, 0);
    container.set(2, "value");

    LazyBlockList<Object> copy = container.copyStructure();
    Assert.assertEquals(container.size(), copy.size());
    Assert.assertTrue(copy.isAllNull());
    Assert.assertEquals(0, copy.materializedLength());
    Assert.assertEquals(LazyBlockList.instanceRamCost(), copy.ramCost());
    for (int block = 0; block < container.size(); block++) {
      Assert.assertNull(copy.get(block));
    }
  }

  @Test
  public void testGeometricGrowthKeepsEverySlot() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 0);
    for (int block = 0; block < 1_000; block++) {
      container.add("v" + block);
    }

    Assert.assertEquals(0, container.firstStoredBlock());
    Assert.assertTrue(container.isDense());
    Assert.assertFalse(container.hasNulls());
    Assert.assertEquals(1_000, container.nonNullBlockCount());
    for (int block = 0; block < 1_000; block++) {
      Assert.assertEquals("v" + block, container.get(block));
    }
    Assert.assertEquals(
        LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(container.materializedLength()),
        container.ramCost());
  }

  @Test
  public void testClearReleasesTheSlots() {
    LazyBlockList<Object> container = new LazyBlockList<>(0, 0);
    container.add("v0");
    Assert.assertTrue(container.materializedLength() > 0);

    container.clear();
    Assert.assertEquals(0, container.size());
    Assert.assertEquals(0, container.materializedLength());
    Assert.assertEquals(LazyBlockList.instanceRamCost(), container.ramCost());
  }
}
