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
 * Block-indexed column storage that stores only written blocks: leading and appended null blocks
 * allocate nothing, and the array is released when the column is all null. {@link #ramCost()}
 * reports the allocated array; the list is append-only.
 */
final class LazyBlockList<T> extends AbstractList<T> implements RandomAccess {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(LazyBlockList.class);

  /** Allocated slots; null when no block is stored. */
  private Object[] blocks;

  /** Index of the first stored block; blocks below it are implicit nulls. */
  private int firstStoredBlock;

  /** Logical block count, including implicit null blocks. */
  private int blockCount;

  /** Stored non-null blocks; the array is released at zero. */
  private int nonNullBlocks;

  /** Slots reserved by the first materialization. */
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

  /** Memory retained by the container, excluding the values. */
  long ramCost() {
    return INSTANCE_SIZE
        + (blocks == null ? 0 : RamUsageEstimator.sizeOfObjectArray(blocks.length));
  }

  /** Retained memory of a container that did not allocate a slot yet. */
  static long instanceRamCost() {
    return INSTANCE_SIZE;
  }

  /** Number of allocated slot references. */
  int materializedLength() {
    return blocks == null ? 0 : blocks.length;
  }

  /** First stored block index. */
  int firstStoredBlock() {
    return firstStoredBlock;
  }

  /** Copies the shape (block count, prefix and capacity) without values. */
  LazyBlockList<T> copyStructure() {
    LazyBlockList<T> copy = new LazyBlockList<>(blockCount, initialCapacity);
    copy.firstStoredBlock = firstStoredBlock;
    if (blocks != null) {
      copy.blocks = new Object[blocks.length];
    }
    return copy;
  }

  /** Array length that covers {@code minLength} slots. */
  static int grownCapacity(int currentLength, int minLength) {
    int grown = currentLength + (currentLength >> 1) + 1;
    return Math.max(grown, minLength);
  }

  /** Clears a slot and releases the array when the column becomes all null. */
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

  /** Reserves the slot of {@code index} and returns its offset. */
  private int ensureSlot(int index) {
    if (blocks == null) {
      // The first stored block is the written one.
      firstStoredBlock = index;
      blocks = new Object[Math.max(initialCapacity, 1)];
      return 0;
    }
    int slot = index - firstStoredBlock;
    if (slot < 0) {
      // A write before the stored range rebases it.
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
