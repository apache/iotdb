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

import org.apache.tsfile.block.column.Column;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Used to manage the slices of the partition. It is all in memory now. */
public class PartitionCache {

  private static final int COMPACT_THRESHOLD = 64;

  private final List<Slice> slices = new ArrayList<>();
  private final List<Long> startOffsets = new ArrayList<>();

  private int headIndex = 0;
  private long nextOffset = 0;
  private long estimatedSize = 0;

  public List<Column[]> getPassThroughResult(Column passThroughIndexes) {
    List<Column[]> result = new ArrayList<>();
    int sliceIndex = findSliceIndex(passThroughIndexes.getLong(0));
    int indexStart = 0;
    for (int i = 1; i < passThroughIndexes.getPositionCount(); i++) {
      if (!inSlice(passThroughIndexes.getLong(i), sliceIndex)) {
        int[] indexArray = new int[i - indexStart];
        for (int j = indexStart; j < i; j++) {
          indexArray[j - indexStart] =
              (int) (passThroughIndexes.getLong(j) - getSliceOffset(sliceIndex));
        }

        result.add(slices.get(sliceIndex).getPassThroughResult(indexArray));
        indexStart = i;
        sliceIndex = findSliceIndex(passThroughIndexes.getLong(i));
      }
    }
    int[] indexArray = new int[passThroughIndexes.getPositionCount() - indexStart];
    for (int j = indexStart; j < passThroughIndexes.getPositionCount(); j++) {
      indexArray[j - indexStart] =
          (int) (passThroughIndexes.getLong(j) - getSliceOffset(sliceIndex));
    }
    result.add(slices.get(sliceIndex).getPassThroughResult(indexArray));
    return result;
  }

  public void addSlice(Slice slice) {
    slices.add(slice);
    startOffsets.add(nextOffset);
    nextOffset += slice.getSize();
    this.estimatedSize += slice.getEstimatedSize();
  }

  /**
   * Evicts leading cached slices whose rows all have partition-relative indices strictly less than
   * {@code minRetainedIndex}, freeing their retained memory while preserving offset continuity for
   * subsequent slices in the same partition.
   */
  public void evictBefore(long minRetainedIndex) {
    while (headIndex < slices.size()) {
      Slice head = slices.get(headIndex);
      long sliceEndOffset = startOffsets.get(headIndex) + head.getSize();
      if (sliceEndOffset <= minRetainedIndex) {
        estimatedSize -= head.getEstimatedSize();
        slices.set(headIndex, null);
        headIndex++;
      } else {
        break;
      }
    }
    if (headIndex == slices.size()) {
      slices.clear();
      startOffsets.clear();
      headIndex = 0;
      estimatedSize = 0;
    } else if (headIndex >= COMPACT_THRESHOLD && headIndex * 2 >= slices.size()) {
      slices.subList(0, headIndex).clear();
      startOffsets.subList(0, headIndex).clear();
      headIndex = 0;
    }
  }

  private long getSliceOffset(int slideIndex) {
    return startOffsets.get(slideIndex);
  }

  private int findSliceIndex(long passThroughIndex) {
    // find the last index that is less than or equal to passThroughIndex
    int left = headIndex;
    int right = startOffsets.size() - 1;
    int result = -1;

    while (left <= right) {
      int mid = left + (right - left) / 2;
      if (startOffsets.get(mid) <= passThroughIndex) {
        result = mid;
        left = mid + 1;
      } else {
        right = mid - 1;
      }
    }
    return result;
  }

  private boolean inSlice(long passThroughIndex, int sliceIndex) {
    return sliceIndex >= headIndex
        && passThroughIndex >= getSliceOffset(sliceIndex)
        && passThroughIndex < getSliceOffset(sliceIndex) + slices.get(sliceIndex).getSize();
  }

  public List<Slice> getSlices() {
    return Collections.unmodifiableList(slices.subList(headIndex, slices.size()));
  }

  public boolean isEmpty() {
    return headIndex >= slices.size();
  }

  public long getEstimatedSize() {
    return estimatedSize;
  }

  public void clear() {
    slices.clear();
    startOffsets.clear();
    headIndex = 0;
    nextOffset = 0;
    estimatedSize = 0;
  }

  public void close() {
    clear();
  }
}
