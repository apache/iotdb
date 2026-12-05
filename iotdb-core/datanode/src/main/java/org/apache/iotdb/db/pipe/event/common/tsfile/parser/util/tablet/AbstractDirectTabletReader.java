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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * The page loop and the row handling shared by the direct tablet readers.
 *
 * <p>The two layouts differ in how the body of a page is decoded and in what makes a row belong to
 * the tablet, but the surrounding loop is the same: decode the time page, clip it to the parsed
 * range, compute the rows that are dropped, then copy the kept rows into the tablet one segment at
 * a time. Only the parts that really differ are left to a subclass:
 *
 * <ul>
 *   <li>how the page is read and split ({@link #loadNextPage()}, {@link #peekNextPageBytes()});
 *   <li>what makes a row survive ({@link #rowSurvives(int)}, {@link #mayDropRows()});
 *   <li>how a segment of kept rows is decoded ({@link #fillSegment(Tablet, int, int)}) and how the
 *       values of a dropped segment are consumed ({@link #skipSegment(int)});
 *   <li>how the delete interval and modification cursors are rewound ({@link #resetScanCursors()}).
 * </ul>
 */
abstract class AbstractDirectTabletReader implements TabletPageReader {

  protected final long startTime;
  protected final long endTime;

  /** The decoded times of the current page. It starts empty and is grown by the first page. */
  protected long[] times = new long[0];

  protected int pageRowCount;
  protected int cursor;
  protected int endRow;
  protected long currentPageRamBytes;
  protected int pageIndex;

  /** The rows of the current page that are dropped as a whole, or null when every row is kept. */
  protected boolean[] rowDropped;

  private final boolean trackPointCounts;
  private long[] parsedCounts;
  private long[] expectedCounts;

  protected AbstractDirectTabletReader(
      final long startTime, final long endTime, final boolean trackPointCounts) {
    this.startTime = startTime;
    this.endTime = endTime;
    this.trackPointCounts = trackPointCounts;
  }

  @Override
  public final boolean hasCurrentRow() {
    return cursor < endRow;
  }

  @Override
  public final int remainingRows() {
    return endRow - cursor;
  }

  @Override
  public final int pageRowCount() {
    return pageRowCount;
  }

  @Override
  public final long currentPageRamBytes() {
    return currentPageRamBytes;
  }

  @Override
  public final long[] parsedCounts() {
    return parsedCounts;
  }

  @Override
  public final long[] expectedCounts() {
    return expectedCounts;
  }

  /**
   * Decodes all the times of the page into the reusable time array.
   *
   * @param expectedCount the row count the page declares, or 0 when its header has no statistics
   */
  protected final void decodeTimes(
      final ByteBuffer timePageData, final Decoder timeDecoder, final int expectedCount)
      throws IOException {
    if (expectedCount > times.length) {
      times = new long[expectedCount];
    }
    int count = 0;
    while (timeDecoder.hasNext(timePageData)) {
      if (count == times.length) {
        times = Arrays.copyOf(times, Math.max(1024, times.length << 1));
      }
      times[count++] = timeDecoder.readLong(timePageData);
    }
    pageRowCount = count;
  }

  /**
   * Intersects the current page with {@code [startTime, endTime]}. The times of a page are sorted,
   * so the rows in the range are contiguous.
   *
   * @return whether the page contains at least one row in the range
   */
  protected final boolean clipPageToRange() {
    final int from = firstRowAtOrAfter(startTime);
    final int to = firstRowAfter(endTime);
    if (from >= to) {
      return false;
    }
    cursor = from;
    endRow = to;
    return true;
  }

  /**
   * Finishes the load of a page: applies the row retention and computes the point counts of the
   * page. The delete interval and modification cursors are rewound before and after the pass,
   * because the retention check and the decode pass both start from the first row of the page.
   */
  protected final void finishPageLoad() {
    resetScanCursors();
    rowDropped = mayDropRows() ? computeRowDropped() : null;
    // The retention pass advanced the cursors to the end of the page, and the counts below must
    // see the modifications of the page from its first row again.
    resetScanCursors();
    if (trackPointCounts) {
      countPagePoints();
    } else {
      parsedCounts = null;
      expectedCounts = null;
    }
    resetScanCursors();
  }

  @Override
  public final void fillTablet(final Tablet tablet, final int maxRows) {
    if (!hasRowDrops()) {
      final int count = Math.min(endRow - cursor, maxRows);
      if (count <= 0) {
        return;
      }
      fillSegment(tablet, cursor, count);
      cursor += count;
      return;
    }

    // The dropped rows break the page into segments of consecutive rows that are kept. Each segment
    // is still filled with one sequential decode per column, and the decoders are advanced over the
    // dropped rows, which are not written to the tablet at all.
    int remainingRows = maxRows;
    while (cursor < endRow && remainingRows > 0) {
      final int segmentStart = nextKeptRow(cursor);
      if (segmentStart > cursor) {
        skipSegment(segmentStart - cursor);
        cursor = segmentStart;
      }
      if (cursor >= endRow) {
        break;
      }
      final int segmentEnd = nextDroppedRow(cursor, Math.min(endRow, cursor + remainingRows));
      fillSegment(tablet, cursor, segmentEnd - cursor);
      remainingRows -= segmentEnd - cursor;
      cursor = segmentEnd;
    }
  }

  /** Whether some row of the current page must not be written to the tablet. */
  protected abstract boolean hasRowDrops();

  /** Whether the model can drop rows of this page at all, so that the bulk path can be kept. */
  protected abstract boolean mayDropRows();

  /** Whether the whole row does not belong to the tablet. */
  protected abstract boolean isRowDropped(int row);

  /** Whether the row has at least one cell that survives the modifications and delete intervals. */
  protected abstract boolean rowSurvives(int row);

  /** Decodes the values of the kept rows {@code [from, from + count)} into the tablet. */
  protected abstract void fillSegment(Tablet tablet, int from, int count);

  /**
   * Consumes the values of {@code count} dropped rows, starting at the current decoder position,
   * without writing them.
   */
  protected abstract void skipSegment(int count);

  /** Rewinds the delete interval and modification cursors to the first interval. */
  protected abstract void resetScanCursors();

  /** Number of value columns of the current chunk, used by the point counts. */
  protected abstract int fieldCount();

  /** Whether the cell of the current page is present (not null). */
  protected abstract boolean isCellPresent(int field, int row);

  /** Whether the cell is hidden by a modification or by a delete interval. */
  protected abstract boolean isCellDeleted(int field, long time);

  /** Releases the decoded value pages of the current page. */
  protected abstract void clearPageValues();

  protected final void clearPage() {
    pageRowCount = 0;
    cursor = 0;
    endRow = 0;
    currentPageRamBytes = 0;
    rowDropped = null;
    parsedCounts = null;
    expectedCounts = null;
    clearPageValues();
  }

  /**
   * Counts, per column, the values that the point metrics report for the current page: the present
   * values, and those that neither a modification nor a delete interval hides.
   */
  private void countPagePoints() {
    final int fields = fieldCount();
    parsedCounts = new long[fields];
    expectedCounts = new long[fields];
    for (int field = 0; field < fields; ++field) {
      for (int row = cursor; row < endRow; ++row) {
        if (!isCellPresent(field, row)) {
          continue;
        }
        ++parsedCounts[field];
        if (!isCellDeleted(field, times[row])) {
          ++expectedCounts[field];
        }
      }
    }
  }

  /**
   * The rows of the page without a surviving cell, or null when every row of the page is kept. The
   * rows are visited in ascending time order so that the forward cursors of the delete intervals
   * stay valid.
   */
  private boolean[] computeRowDropped() {
    boolean[] dropped = null;
    for (int row = 0; row < pageRowCount; ++row) {
      if (!rowSurvives(row)) {
        if (dropped == null) {
          dropped = new boolean[pageRowCount];
        }
        dropped[row] = true;
      }
    }
    return dropped;
  }

  /**
   * The first row in the current page that is not dropped, starting from the given row, or the end
   * of the page if every one of them is dropped.
   */
  private int nextKeptRow(final int from) {
    int row = from;
    while (row < endRow && isRowDropped(row)) {
      ++row;
    }
    return row;
  }

  /** The first dropped row in [from, limit), or limit if every row of the range is kept. */
  private int nextDroppedRow(final int from, final int limit) {
    int row = from + 1;
    while (row < limit && !isRowDropped(row)) {
      ++row;
    }
    return row;
  }

  private int firstRowAtOrAfter(final long time) {
    int low = 0;
    int high = pageRowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] < time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  private int firstRowAfter(final long time) {
    int low = 0;
    int high = pageRowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] <= time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }
}
