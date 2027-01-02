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
 * allocate nothing, and the array is released as soon as the column becomes all null.
 *
 * <p>Delegates to one of two storage states:
 *
 * <ul>
 *   <li>{@link AllNullStorage}: stateless singleton used when every logical block is null;
 *   <li>{@link MaterializedStorage}: offset-based array storage that always holds at least one
 *       non-null block.
 * </ul>
 */
final class LazyBlockList<T> extends AbstractList<T> implements RandomAccess {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(LazyBlockList.class);

  /** Current storage state: either the all-null singleton or a materialized array. */
  private BlockStorage<T> storage;

  /** Logical block count, including implicit leading and trailing null blocks. */
  private int blockCount;

  /** Capacity hint reserved upon the first materialization. */
  private int initialCapacity;

  LazyBlockList(int blockCount, int preallocatedBlockNum) {
    if (blockCount < 0) {
      throw new IllegalArgumentException("blockCount must be non-negative: " + blockCount);
    }
    this.blockCount = blockCount;
    this.initialCapacity = Math.max(0, preallocatedBlockNum);
    this.storage = AllNullStorage.instance();
  }

  @Override
  public int size() {
    return blockCount;
  }

  @Override
  public T get(int index) {
    Objects.checkIndex(index, blockCount);
    return storage.get(index);
  }

  @Override
  public T set(int index, T element) {
    Objects.checkIndex(index, blockCount);
    if (element == null) {
      T previous = storage.clearSlot(index);
      if (previous != null && storage.isAllNull()) {
        // Materialized -> AllNull: release the array immediately.
        storage = AllNullStorage.instance();
      }
      return previous;
    }
    if (storage.isAllNull()) {
      // AllNull -> Materialized: blocks before index stay unallocated.
      storage = MaterializedStorage.fromFirstWrite(index, element, initialCapacity);
      return null;
    }
    return storage.setNonNull(index, element);
  }

  @Override
  public boolean add(T element) {
    int index = blockCount++;
    if (element != null) {
      if (storage.isAllNull()) {
        storage = MaterializedStorage.fromFirstWrite(index, element, initialCapacity);
      } else {
        storage.appendNonNull(index, element);
      }
    }
    return true;
  }

  @Override
  public void add(int index, T element) {
    Objects.checkIndex(index, blockCount + 1);
    if (index != blockCount) {
      throw new UnsupportedOperationException("An aligned column is append-only");
    }
    add(element);
  }

  @Override
  public void clear() {
    storage = AllNullStorage.instance();
    blockCount = 0;
  }

  /** True when no non-null block exists and no backing array is allocated. */
  boolean isAllNull() {
    return storage.isAllNull();
  }

  /** True when at least one logical block is null. */
  boolean hasNulls() {
    return storage.nonNullCount() < blockCount;
  }

  /**
   * Reserves slot capacity for a bulk append. Existing null slots remain lazy; only the backing
   * offset array is sized so the following block writes do not repeatedly copy it.
   */
  void reserveCapacity(int targetBlockCount) {
    if (targetBlockCount <= 0) {
      return;
    }
    if (storage.isAllNull()) {
      initialCapacity = Math.max(initialCapacity, targetBlockCount);
    } else if (storage instanceof MaterializedStorage) {
      ((MaterializedStorage<?>) storage).reserveCapacity(targetBlockCount);
    }
  }

  /** True when every logical block is non-null. */
  boolean isDense() {
    return storage.nonNullCount() == blockCount;
  }

  /** Number of stored non-null blocks. */
  int nonNullBlockCount() {
    return storage.nonNullCount();
  }

  /** Memory retained by the container, excluding the referenced block values. */
  long ramCost() {
    return INSTANCE_SIZE + storage.ramCost();
  }

  /** Retained memory of a container that has not materialized an array yet. */
  static long instanceRamCost() {
    return INSTANCE_SIZE;
  }

  /** Retained memory of the materialized state object, excluding the slot array. */
  static long materializedInstanceRamCost() {
    return MaterializedStorage.INSTANCE_SIZE;
  }

  /** Number of allocated slot references (0 in the all-null state). */
  int materializedLength() {
    return storage.materializedLength();
  }

  /** First stored block index (0 when all-null). */
  int firstStoredBlock() {
    return storage.firstStoredBlock();
  }

  /**
   * Copies the logical shape (block count and capacity hint) without values. The copy stays
   * all-null, so it allocates nothing until the first non-null write.
   */
  LazyBlockList<T> copyStructure() {
    int capacityHint = Math.max(initialCapacity, storage.materializedLength());
    return new LazyBlockList<>(blockCount, capacityHint);
  }

  /** Array length that covers {@code minLength} slots with geometric growth. */
  static int grownCapacity(int currentLength, int minLength) {
    int grown = currentLength + (currentLength >> 1) + 1;
    if (grown < 0) {
      return minLength;
    }
    return Math.max(grown, minLength);
  }

  // ==================== Internal storage strategies ====================

  private interface BlockStorage<T> {
    T get(int index);

    T setNonNull(int index, T element);

    void appendNonNull(int index, T element);

    T clearSlot(int index);

    boolean isAllNull();

    int nonNullCount();

    int materializedLength();

    int firstStoredBlock();

    long ramCost();
  }

  /** Stateless singleton: every logical block is null and no heap array is allocated. */
  private static final class AllNullStorage<T> implements BlockStorage<T> {

    private static final AllNullStorage<?> INSTANCE = new AllNullStorage<>();

    @SuppressWarnings("unchecked")
    static <T> AllNullStorage<T> instance() {
      return (AllNullStorage<T>) INSTANCE;
    }

    @Override
    public T get(int index) {
      return null;
    }

    @Override
    public T setNonNull(int index, T element) {
      throw new IllegalStateException("AllNullStorage must transition before writing non-null");
    }

    @Override
    public void appendNonNull(int index, T element) {
      throw new IllegalStateException("AllNullStorage must transition before appending non-null");
    }

    @Override
    public T clearSlot(int index) {
      return null;
    }

    @Override
    public boolean isAllNull() {
      return true;
    }

    @Override
    public int nonNullCount() {
      return 0;
    }

    @Override
    public int materializedLength() {
      return 0;
    }

    @Override
    public int firstStoredBlock() {
      return 0;
    }

    @Override
    public long ramCost() {
      return 0L;
    }
  }

  /**
   * Offset-array storage for a column with at least one non-null block.
   *
   * <p>Invariant: {@code blocks != null} and {@code nonNullBlocks >= 1}. Indices below {@code
   * firstStoredBlock} and above {@code firstStoredBlock + blocks.length} are implicit nulls.
   */
  private static final class MaterializedStorage<T> implements BlockStorage<T> {

    private static final long INSTANCE_SIZE =
        RamUsageEstimator.shallowSizeOfInstance(MaterializedStorage.class);

    private Object[] blocks;
    private int firstStoredBlock;
    private int nonNullBlocks;

    static <T> MaterializedStorage<T> fromFirstWrite(int index, T element, int initialCapacity) {
      return new MaterializedStorage<>(index, element, initialCapacity);
    }

    private MaterializedStorage(int firstStoredBlock, T firstElement, int initialCapacity) {
      this.firstStoredBlock = firstStoredBlock;
      this.blocks = new Object[Math.max(initialCapacity, 1)];
      this.blocks[0] = firstElement;
      this.nonNullBlocks = 1;
    }

    @Override
    @SuppressWarnings("unchecked")
    public T get(int index) {
      int slot = index - firstStoredBlock;
      return (slot >= 0 && slot < blocks.length) ? (T) blocks[slot] : null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public T setNonNull(int index, T element) {
      int slot = index - firstStoredBlock;
      if (slot < 0) {
        rebaseLeft(index);
        blocks[0] = element;
        nonNullBlocks++;
        return null;
      }
      if (slot >= blocks.length) {
        blocks = Arrays.copyOf(blocks, grownCapacity(blocks.length, slot + 1));
        blocks[slot] = element;
        nonNullBlocks++;
        return null;
      }
      T previous = (T) blocks[slot];
      blocks[slot] = element;
      if (previous == null) {
        nonNullBlocks++;
      }
      return previous;
    }

    @Override
    public void appendNonNull(int index, T element) {
      int slot = index - firstStoredBlock;
      if (slot < 0) {
        throw new IllegalStateException("Cannot append before the first stored block");
      }
      if (slot >= blocks.length) {
        blocks = Arrays.copyOf(blocks, grownCapacity(blocks.length, slot + 1));
      }
      blocks[slot] = element;
      nonNullBlocks++;
    }

    @Override
    @SuppressWarnings("unchecked")
    public T clearSlot(int index) {
      int slot = index - firstStoredBlock;
      if (slot < 0 || slot >= blocks.length) {
        return null;
      }
      T previous = (T) blocks[slot];
      if (previous == null) {
        return null;
      }
      blocks[slot] = null;
      nonNullBlocks--;
      return previous;
    }

    @Override
    public boolean isAllNull() {
      return nonNullBlocks == 0;
    }

    @Override
    public int nonNullCount() {
      return nonNullBlocks;
    }

    @Override
    public int materializedLength() {
      return blocks.length;
    }

    @Override
    public int firstStoredBlock() {
      return firstStoredBlock;
    }

    @Override
    public long ramCost() {
      return INSTANCE_SIZE + RamUsageEstimator.sizeOfObjectArray(blocks.length);
    }

    void reserveCapacity(int targetBlockCount) {
      int required = targetBlockCount - firstStoredBlock;
      if (required > blocks.length) {
        blocks = Arrays.copyOf(blocks, required);
      }
    }

    private void rebaseLeft(int newFirstStoredBlock) {
      int shift = firstStoredBlock - newFirstStoredBlock;
      Object[] rebased = new Object[blocks.length + shift];
      System.arraycopy(blocks, 0, rebased, shift, blocks.length);
      blocks = rebased;
      firstStoredBlock = newFirstStoredBlock;
    }
  }
}
