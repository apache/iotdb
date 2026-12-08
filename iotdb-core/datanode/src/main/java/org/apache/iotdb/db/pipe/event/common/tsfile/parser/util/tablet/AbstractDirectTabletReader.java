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
 *   <li>how the page is read and split ({@link #loadNextPage()});
 *   <li>which row runs are dropped ({@link #buildDroppedRows(RowRuns)}) and how a column's points
 *       are counted ({@link #countField(int, long[], long[])});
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

  /** The dropped runs of the current page. Empty when every clipped row is kept. */
  private final RowRuns droppedRows = new RowRuns();

  /** The first dropped run that can still overlap {@link #cursor}. */
  private int nextDropRun;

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
   * Finishes the load of a page. The deletion runs and the dropped runs are built from the time
   * order of the page, so neither pass visits the rows one by one. The delete-interval cursor is
   * rewound afterwards for the next page.
   */
  protected final void finishPageLoad() {
    prepareDeletionMarks();
    droppedRows.clear();
    buildDroppedRows(droppedRows);
    nextDropRun = 0;
    if (trackPointCounts) {
      countPagePoints();
    } else {
      parsedCounts = null;
      expectedCounts = null;
    }
    resetScanCursors();
  }

  /**
   * Builds the deletion runs of the current page from the modification ranges and the delete
   * intervals. Called once, before the dropped runs and the point counts.
   */
  protected abstract void prepareDeletionMarks();

  /**
   * Writes the runs of clipped rows that must not be emitted. The runs are normalized by the
   * caller's {@link RowRuns#normalize()} before this returns.
   */
  protected abstract void buildDroppedRows(RowRuns droppedRows);

  @Override
  public final void fillTablet(final Tablet tablet, final int maxRows) {
    if (droppedRows.isEmpty()) {
      final int count = Math.min(endRow - cursor, maxRows);
      if (count <= 0) {
        return;
      }
      fillSegment(tablet, cursor, count);
      cursor += count;
      return;
    }

    // Dropped runs are sorted and disjoint, so the cursor jumps from one boundary to the next. A
    // kept run is decoded in one call and a dropped run is skipped in one call.
    int written = 0;
    while (cursor < endRow && written < maxRows) {
      while (nextDropRun < droppedRows.size() && droppedRows.end(nextDropRun) <= cursor) {
        ++nextDropRun;
      }
      final int boundary =
          nextDropRun < droppedRows.size() ? droppedRows.start(nextDropRun) : endRow;
      if (cursor < boundary) {
        final int count = Math.min(Math.min(boundary, endRow) - cursor, maxRows - written);
        fillSegment(tablet, cursor, count);
        cursor += count;
        written += count;
        continue;
      }
      if (nextDropRun >= droppedRows.size()) {
        break;
      }
      final int dropEnd = Math.min(droppedRows.end(nextDropRun), endRow);
      if (cursor < dropEnd) {
        skipSegment(dropEnd - cursor);
        cursor = dropEnd;
      }
      ++nextDropRun;
    }
  }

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

  /**
   * Adds the present and surviving point counts of one column. The count is the length of the
   * clipped page minus the null runs and the deletion runs, not a test of each row.
   */
  protected abstract void countField(int field, long[] parsedCounts, long[] expectedCounts);

  /** Releases the decoded value pages of the current page. */
  protected abstract void clearPageValues();

  protected final void clearPage() {
    pageRowCount = 0;
    cursor = 0;
    endRow = 0;
    currentPageRamBytes = 0;
    droppedRows.clear();
    nextDropRun = 0;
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
      countField(field, parsedCounts, expectedCounts);
    }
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
