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
import org.apache.tsfile.encoding.decoder.PlainDecoder;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Shared page loop and row handling of the direct tablet readers. A page with no surviving row is
 * skipped, and its point counts are reported with the next page.
 */
abstract class AbstractDirectTabletReader implements TabletPageReader {

  private static final long[] EMPTY_LONGS = new long[0];

  /** Drop the retained timing array after a large page so an idle reader does not pin it. */
  private static final int MAX_RETAINED_TIME_ARRAY_CAPACITY = 65_536;

  protected final long startTime;
  protected final long endTime;
  protected final boolean trackPointCounts;
  private final boolean unboundedTimeRange;

  protected long[] times = EMPTY_LONGS;
  protected int pageRowCount;
  protected int cursor;
  protected int endRow;
  protected int remainingKeptRows;
  protected long currentPageRamBytes;
  protected int pageIndex;

  private final RowRuns droppedRows = new RowRuns();
  private int nextDropRun;

  private long[] accumulatedParsedCounts;
  private long[] accumulatedExpectedCounts;
  private boolean hasPendingCounts;

  protected AbstractDirectTabletReader(
      final long startTime, final long endTime, final boolean trackPointCounts) {
    this.startTime = startTime;
    this.endTime = endTime;
    this.trackPointCounts = trackPointCounts;
    this.unboundedTimeRange = startTime == Long.MIN_VALUE && endTime == Long.MAX_VALUE;
  }

  @Override
  public final boolean hasCurrentRow() {
    return remainingKeptRows > 0;
  }

  @Override
  public final int remainingRows() {
    return remainingKeptRows;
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
  public final boolean hasPendingPointCounts() {
    return hasPendingCounts;
  }

  @Override
  public final long[] parsedCounts() {
    return accumulatedParsedCounts;
  }

  @Override
  public final long[] expectedCounts() {
    return accumulatedExpectedCounts;
  }

  @Override
  public final void resetPendingPointCounts() {
    if (!hasPendingCounts) {
      return;
    }
    Arrays.fill(accumulatedParsedCounts, 0L);
    Arrays.fill(accumulatedExpectedCounts, 0L);
    hasPendingCounts = false;
  }

  /**
   * Decodes the time page into {@link #times}. {@code expectedCount} is the row count advertised by
   * the page statistics; it is used as the exact initial capacity when present, otherwise the array
   * starts empty and grows as the decoder produces timestamps (single-page chunks keep their
   * statistics on the chunk header, and older files may omit them).
   */
  protected final void decodeTimes(
      final ByteBuffer timePageData, final Decoder timeDecoder, final int expectedCount)
      throws IOException {
    if (!timePageData.hasRemaining()) {
      pageRowCount = 0;
      return;
    }
    // For PLAIN the payload gives the exact row count, even without page statistics.
    if (timeDecoder.getClass() == PlainDecoder.class
        && timePageData.remaining() % Long.BYTES == 0) {
      pageRowCount = timePageData.remaining() / Long.BYTES;
      if (times.length < pageRowCount) {
        times = new long[pageRowCount];
      }
      ColumnKind.readLongs(timePageData, times, 0, pageRowCount);
      return;
    }
    final int initialCapacity = Math.max(0, expectedCount);
    long[] localTimes = initialCapacity > times.length ? new long[initialCapacity] : times;
    int count = 0;
    while (timeDecoder.hasNext(timePageData)) {
      if (count == localTimes.length) {
        final int nextLength =
            count >= (Integer.MAX_VALUE >>> 1) ? Integer.MAX_VALUE : Math.max(1024, count << 1);
        localTimes = Arrays.copyOf(localTimes, nextLength);
      }
      localTimes[count++] = timeDecoder.readLong(timePageData);
    }
    times = localTimes;
    pageRowCount = count;
  }

  /** Intersects the page with {@code [startTime, endTime]}; its times are sorted. */
  protected final boolean clipPageToRange() {
    if (pageRowCount <= 0) {
      return false;
    }
    if (unboundedTimeRange) {
      cursor = 0;
      endRow = pageRowCount;
      return true;
    }
    if (times[pageRowCount - 1] < startTime || times[0] > endTime) {
      return false;
    }
    if (times[0] >= startTime && times[pageRowCount - 1] <= endTime) {
      cursor = 0;
      endRow = pageRowCount;
      return true;
    }
    final int from = TimeRangeSet.lowerBound(times, 0, pageRowCount, startTime);
    final int to = TimeRangeSet.upperBound(times, from, pageRowCount, endTime);
    if (from >= to) {
      return false;
    }
    cursor = from;
    endRow = to;
    return true;
  }

  /**
   * Builds the dropped runs and accumulates the page point counts.
   *
   * @return whether a row survives; false lets the caller skip to the next page
   */
  protected final boolean finishPageLoad() {
    prepareDeletions();
    droppedRows.clear();
    buildDroppedRows(droppedRows);
    nextDropRun = 0;
    remainingKeptRows = (endRow - cursor) - droppedRows.totalLength();

    if (trackPointCounts) {
      accumulatePagePoints();
    }
    return remainingKeptRows > 0;
  }

  /** Records the counts of a column of a page that is skipped without decompression. */
  protected final void recordSkippedDeletedFieldCount(final int field, final long presentCount) {
    if (!trackPointCounts || presentCount <= 0) {
      return;
    }
    ensureCountArrays();
    accumulatedParsedCounts[field] += presentCount;
    hasPendingCounts = true;
  }

  @Override
  public final void fillTablet(final Tablet tablet, final int maxRows) {
    if (remainingKeptRows <= 0 || maxRows <= 0) {
      return;
    }
    if (droppedRows.isEmpty()) {
      final int count = Math.min(remainingKeptRows, maxRows);
      fillSegment(tablet, cursor, count);
      cursor += count;
      remainingKeptRows -= count;
      return;
    }

    int written = 0;
    while (remainingKeptRows > 0 && written < maxRows) {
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
        remainingKeptRows -= count;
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

  protected final void clearPage() {
    pageRowCount = 0;
    cursor = 0;
    endRow = 0;
    remainingKeptRows = 0;
    currentPageRamBytes = 0;
    droppedRows.clear();
    nextDropRun = 0;
    if (times.length > MAX_RETAINED_TIME_ARRAY_CAPACITY) {
      times = EMPTY_LONGS;
    }
    clearPageValues();
  }

  /** Releases the page buffers and the time array, so a closed reader does not pin them. */
  protected final void releaseBuffers() {
    clearPage();
    times = EMPTY_LONGS;
  }

  private void accumulatePagePoints() {
    ensureCountArrays();
    final int fields = fieldCount();
    for (int field = 0; field < fields; ++field) {
      countField(field, accumulatedParsedCounts, accumulatedExpectedCounts);
    }
    hasPendingCounts = true;
  }

  private void ensureCountArrays() {
    if (accumulatedParsedCounts == null) {
      final int fields = fieldCount();
      accumulatedParsedCounts = new long[fields];
      accumulatedExpectedCounts = new long[fields];
    }
  }

  /** Builds the deletion runs of the current page from the immutable deletion sets. */
  protected abstract void prepareDeletions();

  /** Writes the runs of clipped rows that must not be emitted. */
  protected abstract void buildDroppedRows(RowRuns droppedRows);

  /** Decodes the values of the kept rows {@code [from, from + count)} into the tablet. */
  protected abstract void fillSegment(Tablet tablet, int from, int count);

  /** Consumes the values of {@code count} dropped rows without writing them. */
  protected abstract void skipSegment(int count);

  /** Number of value columns of the current chunk, used by the point counts. */
  protected abstract int fieldCount();

  /** Adds the present and surviving point counts of one column. */
  protected abstract void countField(int field, long[] parsedCounts, long[] expectedCounts);

  /** Releases the decoded value pages of the current page. */
  protected abstract void clearPageValues();
}
