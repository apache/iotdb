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

import java.util.AbstractList;
import java.util.Arrays;
import java.util.Objects;
import java.util.RandomAccess;

/**
 * The block container of one column of a memtable list.
 *
 * <p>An aligned column is addressed by block index, but most of its blocks are null: a wide device
 * has many columns that are never written, and a column extended after the device already has open
 * blocks is null in all of them. The container therefore only stores the contiguous range of blocks
 * that received a value:
 *
 * <ul>
 *   <li>{@link #blockCount} is the logical length, so readers address the column exactly like a
 *       dense list;
 *   <li>{@link #firstStoredBlock} is the first block backed by the array. Every block below it is
 *       an implicit null, so a leading run of null blocks never allocates and a write far ahead of
 *       the earlier blocks only reserves the slots it needs;
 *   <li>appending a null block only increments {@link #blockCount}; the array is released again
 *       once every stored block becomes null, so blocks added as null never allocate.
 * </ul>
 *
 * <p>{@link #ramCost()} reports the array that is actually allocated, so the memtable accounting
 * charges the retained memory instead of one reference per block. The list is append-only: aligned
 * columns are written in block order.
 */
final class LazyBlockList<T> extends AbstractList<T> implements RandomAccess {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(LazyBlockList.class);

  /** Slots of the blocks [firstStoredBlock, firstStoredBlock + blocks.length); null if unset. */
  private Object[] blocks;

  /** Absolute index of {@code blocks[0]}; the blocks below it are implicit nulls. */
  private int firstStoredBlock;

  /** Number of blocks this column covers, including the implicit null blocks. */
  private int blockCount;

  /** Number of non-null stored blocks, so the array is released when the column is all null. */
  private int nonNullBlocks;

  /**
   * Slots reserved by the first materialization. A column that is never written allocates nothing,
   * so the many empty columns of a wide device stay free.
   */
  private final int initialCapacity;

  LazyBlockList(int blockCount, int preallocatedBlockNum) {
    this.blockCount = blockCount;
    this.initialCapacity = Math.max(0, preallocatedBlockNum);
  }

  @Override
  public int size() {
    return blockCount;
  }

  @Override
  @SuppressWarnings("unchecked")
  public T get(int index) {
    Objects.checkIndex(index, blockCount);
    if (blocks == null || index < firstStoredBlock) {
      return null;
    }
    int slot = index - firstStoredBlock;
    return slot < blocks.length ? (T) blocks[slot] : null;
  }

  @Override
  @SuppressWarnings("unchecked")
  public T set(int index, T element) {
    Objects.checkIndex(index, blockCount);
    if (element == null) {
      return clearSlot(index);
    }
    int slot = ensureSlot(index);
    T previous = (T) blocks[slot];
    blocks[slot] = element;
    if (previous == null) {
      nonNullBlocks++;
    }
    return previous;
  }

  @Override
  public void add(int index, T element) {
    Objects.checkIndex(index, blockCount + 1);
    if (index != blockCount) {
      throw new UnsupportedOperationException("An aligned column is append-only");
    }
    blockCount++;
    if (element != null) {
      set(blockCount - 1, element);
    }
  }

  @Override
  public void clear() {
    blocks = null;
    firstStoredBlock = 0;
    blockCount = 0;
    nonNullBlocks = 0;
  }

  /** Memory retained by this container, excluding the values it points to. */
  long ramCost() {
    return INSTANCE_SIZE
        + (blocks == null ? 0 : RamUsageEstimator.sizeOfObjectArray(blocks.length));
  }

  /** Retained memory of a container that did not allocate a slot yet. */
  static long instanceRamCost() {
    return INSTANCE_SIZE;
  }

  /** Number of slot references actually allocated; the leading null blocks are not included. */
  int materializedLength() {
    return blocks == null ? 0 : blocks.length;
  }

  /** Absolute index of the first stored block; only meaningful when a slot is allocated. */
  int firstStoredBlock() {
    return firstStoredBlock;
  }

  /**
   * Copy the block count, the leading null range and the allocated capacity, leaving the slots
   * empty. The caller fills the values it wants to keep, which keeps {@link #ramCost()} identical
   * to the source.
   */
  LazyBlockList<T> copyStructure() {
    LazyBlockList<T> copy = new LazyBlockList<>(blockCount, initialCapacity);
    copy.firstStoredBlock = firstStoredBlock;
    if (blocks != null) {
      copy.blocks = new Object[blocks.length];
    }
    return copy;
  }

  /** Array length that holds at least {@code minLength} slots of the current array. */
  static int grownCapacity(int currentLength, int minLength) {
    int grown = currentLength + (currentLength >> 1) + 1;
    return Math.max(grown, minLength);
  }

  /** Store a null in a slot; the array is released once every block became null again. */
  @SuppressWarnings("unchecked")
  private T clearSlot(int index) {
    if (blocks == null || index < firstStoredBlock) {
      return null;
    }
    int slot = index - firstStoredBlock;
    if (slot >= blocks.length) {
      return null;
    }
    T previous = (T) blocks[slot];
    if (previous == null) {
      return null;
    }
    blocks[slot] = null;
    if (--nonNullBlocks == 0) {
      // The column is all null again: drop the array instead of keeping a table of null slots.
      blocks = null;
      firstStoredBlock = 0;
    }
    return previous;
  }

  /** Reserve the slot of {@code index} and return its offset in the array. */
  private int ensureSlot(int index) {
    if (blocks == null) {
      // The first stored block is the written one: the leading null blocks stay unallocated.
      firstStoredBlock = index;
      blocks = new Object[Math.max(initialCapacity, 1)];
      return 0;
    }
    int slot = index - firstStoredBlock;
    if (slot < 0) {
      // A write before the stored range rebases it; aligned writes are append-only in practice.
      int shift = firstStoredBlock - index;
      Object[] rebased = new Object[blocks.length + shift];
      System.arraycopy(blocks, 0, rebased, shift, blocks.length);
      blocks = rebased;
      firstStoredBlock = index;
      return 0;
    }
    if (slot >= blocks.length) {
      blocks = Arrays.copyOf(blocks, grownCapacity(blocks.length, slot + 1));
    }
    return slot;
  }
}
