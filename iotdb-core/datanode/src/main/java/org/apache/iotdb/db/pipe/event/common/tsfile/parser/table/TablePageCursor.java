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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.reader.IChunkReader;
import org.apache.tsfile.read.reader.IPageReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * A cursor over the decoded pages of a table chunk reader.
 *
 * <p>The cursor decodes one page at a time into a {@link TsBlock} and exposes only the contiguous
 * row range of that page which overlaps {@code [startTime, endTime]}. The pages that are entirely
 * out of the range are skipped before they are decoded, so the caller always sees a page whose
 * first row is in the range and never has to check the times row by row.
 */
final class TablePageCursor {

  private final long startTime;
  private final long endTime;

  private Iterator<IPageReader> pageReaderIterator;
  private List<TSDataType> selectedFieldDataTypes;

  private TsBlock currentBlock;
  private long[] currentTimes;
  private Column[] currentValueColumns;
  private int toIndex;
  private int currentIndex;

  TablePageCursor(final long startTime, final long endTime) {
    this.startTime = startTime;
    this.endTime = endTime;
  }

  /** Whether the current page still has an unparsed row, like {@code BatchData#hasCurrent}. */
  boolean hasCurrentRow() {
    return currentBlock != null && currentIndex < toIndex;
  }

  /** The index of the row being parsed in the current page. */
  int currentIndex() {
    return currentIndex;
  }

  /** The number of unparsed rows left in the current page. */
  int remainingRows() {
    return currentBlock == null ? 0 : toIndex - currentIndex;
  }

  /** The decoded value columns of the current page, without the time column. */
  Column[] valueColumns() {
    return currentValueColumns;
  }

  /**
   * The decoded timestamps of the current page, or {@code null} if the page is not backed by a
   * plain time column and the times have to be read one by one.
   */
  long[] times() {
    return currentTimes;
  }

  /** The time of the given row of the current page. */
  long timeAt(final int index) {
    return currentTimes != null ? currentTimes[index] : currentBlock.getTimeByIndex(index);
  }

  /** Moves the cursor forward by the given number of rows. */
  void advance(final int count) {
    currentIndex += count;
  }

  /**
   * Decodes the next page that contains at least one row in {@code [startTime, endTime]}.
   *
   * @return the decoded block, or {@code null} if no such page is left
   */
  TsBlock loadNextBlock(
      final IChunkReader chunkReader, final List<TSDataType> dataTypeList, final int deviceIdSize)
      throws IOException {
    if (pageReaderIterator == null) {
      pageReaderIterator = chunkReader.loadPageReaderList().iterator();
      selectedFieldDataTypes =
          new ArrayList<>(dataTypeList.subList(deviceIdSize, dataTypeList.size()));
    }

    while (pageReaderIterator.hasNext()) {
      final IPageReader pageReader = pageReaderIterator.next();
      // The page reader has to be told the types of the selected fields before the page can be
      // decoded into a ts block. This is done per page, so that the pages pruned by the time filter
      // never allocate anything
      pageReader.initTsBlockBuilder(selectedFieldDataTypes);
      final TsBlock block = pageReader.getAllSatisfiedData();
      if (block == null || block.getPositionCount() == 0) {
        continue;
      }

      final int from = firstRowAtOrAfter(block, startTime);
      final int to = firstRowAfter(block, endTime);
      if (from >= to) {
        continue;
      }

      currentBlock = block;
      currentValueColumns = block.getValueColumns();
      currentTimes =
          block.getTimeColumn() instanceof TimeColumn
              ? ((TimeColumn) block.getTimeColumn()).getTimes()
              : null;
      toIndex = to;
      currentIndex = from;
      return block;
    }

    clear();
    return null;
  }

  /** Drops the current page, so that a new chunk reader can be iterated from the beginning. */
  void reset() {
    pageReaderIterator = null;
    selectedFieldDataTypes = null;
    clear();
  }

  private void clear() {
    currentBlock = null;
    currentTimes = null;
    currentValueColumns = null;
    toIndex = 0;
    currentIndex = 0;
  }

  /** The first row of the page whose time is not before the given time. */
  private static int firstRowAtOrAfter(final TsBlock block, final long time) {
    int low = 0;
    int high = block.getPositionCount();
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (block.getTimeByIndex(mid) < time) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  /** The first row of the page whose time is after the given time. */
  private static int firstRowAfter(final TsBlock block, final long time) {
    int low = 0;
    int high = block.getPositionCount();
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (block.getTimeByIndex(mid) <= time) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }
}
