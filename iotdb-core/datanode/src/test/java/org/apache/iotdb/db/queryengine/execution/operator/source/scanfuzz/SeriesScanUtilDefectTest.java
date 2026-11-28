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

package org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz;

import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanFuzzDriver.Agg;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.FileNode;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Model;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.addDiskChunk;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.create;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.page;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.ranges;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.row;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.ASC;

/**
 * One minimal scenario per known defect of {@link
 * org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil} and of the readers it
 * uses. Every test asserts the correct result, so it fails as long as its defect exists; {@link
 * SeriesScanKnownIssues} lists the same defects for the randomized test and should shrink as they
 * are fixed.
 *
 * <p>Each test spells its scenario out: which files hold which rows, what was deleted, and what a
 * correct scan returns. The expectations rest on three rules of the storage engine:
 *
 * <ul>
 *   <li>At one timestamp the newer writer wins: an unordered file over a sequence file, then the
 *       later file; inside an open file, a memory table over the flushed chunks, and the later
 *       memory table.
 *   <li>The tree model drops a row whose queried values are all null; the table model keeps it.
 *   <li>Statistics may stand in for data only when they describe exactly the rows the data yields.
 * </ul>
 */
public class SeriesScanUtilDefectTest {

  @After
  public void restoreConfig() {
    IoTDBDescriptor.getInstance().getConfig().setStreamingQueryMemChunk(true);
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // the rows a scan returns
  /////////////////////////////////////////////////////////////////////////////////////////////////

  @Test
  public void valueDeletionOfFlushingMemoryTableIsAppliedWhenMerged() throws IOException {
    // s0 of the memory table was deleted at 1 and 2 while the table was flushing
    SeriesScanScenario s = alignedTree();
    FileNode flushed = s.addFile(true, false, 1);
    addDiskChunk(flushed, page(row(2, 200L, null)));
    FileNode flushing = s.addFile(false, true, 2);
    s.addMemChunk(flushing, page(row(1, 10L, 1L), row(2, 20L, 2L)));
    flushing.memChunks.get(0).valueDeletions.get(0).addAll(ranges(1, 2));

    assertRows(s, row(1, null, 1L), row(2, 200L, 2L));
  }

  @Test
  public void valueDeletionOfMemoryTableIsAppliedWithTwoTVLists() throws IOException {
    SeriesScanScenario s = alignedTree();
    FileNode open = s.addFile(false, true, 1);
    s.addMemChunk(open, page(row(1, 10L, 1L)), page(row(2, 20L, 2L)));
    open.memChunks.get(0).valueDeletions.get(0).addAll(ranges(1, 2));

    assertRows(s, row(1, null, 1L), row(2, null, 2L));
  }

  @Test
  public void newerMemoryTableWinsAtSharedTimestamp() throws IOException {
    // timestamp 3 was written again while the older table was flushing
    SeriesScanScenario s = create(Model.NON_ALIGNED, ASC, TSDataType.INT64);
    FileNode open = s.addFile(false, true, 1);
    s.addMemChunk(open, page(row(1, 10L), row(3, 30L)));
    s.addMemChunk(open, page(row(3, 999L), row(4, 40L)));

    assertRows(s, row(1, 10L), row(3, 999L), row(4, 40L));
  }

  @Test
  public void offsetDoesNotSkipAChunkThatOverlapsUnpackedData() throws IOException {
    // the sequence file at 1 and 2 was deleted entirely; the unordered file carries the newer
    // value at 2 and 3, so the rows are 2:20, 3:30, 4:4 and an offset of 2 leaves 4:4
    SeriesScanScenario s = overlappingAfterChunklessFile();
    s.offset = 2;
    s.limit = 2;

    assertRows(s, row(4, 4L));
  }

  @Test
  public void offsetCountsRowsWithoutValues() throws IOException {
    // s1 was deleted everywhere, which leaves row 2 without any value; the rows are 1, 3, 4, 5
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(
        file,
        page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)),
        page(row(4, 4L, null), row(5, 5L, null)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(1).addAll(ranges(1, 5));
    s.queryAllSensors = true;
    s.offset = 3;
    s.limit = 5;

    assertRows(s, row(5, 5L, null));
  }

  @Test
  public void pushDownFilterIsAppliedToDeletedValues() throws IOException {
    // the table model keeps the row at 2 once its only value is deleted, and a null is not
    // "!= 173"
    SeriesScanScenario s = create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64);
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 10L), row(2, 20L), row(3, 30L)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(0).addAll(ranges(2, 2));
    s.pushDownFilter = ValueFilterApi.notEq(0, 173L, TSDataType.INT64);

    assertRows(s, row(1, 10L), row(3, 30L));
  }

  @Test
  public void nonStreamingMemoryPageCountsItsNullRowsForTheOffset() throws IOException {
    // the table model keeps the rows at 1 and 2, so an offset of 1 leaves the rows 2 and 3
    SeriesScanScenario s = create(Model.ALIGNED_TABLE, ASC, TSDataType.DOUBLE);
    FileNode open = s.addFile(true, true, 1);
    s.addMemChunk(
        open, page(row(1, new Object[] {null}), row(2, new Object[] {null}), row(3, 3.0)));
    s.config.streaming = false;
    s.offset = 1;
    s.limit = 5;

    assertRows(s, row(2, new Object[] {null}), row(3, 3.0));
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // what an aggregation computes from statistics
  /////////////////////////////////////////////////////////////////////////////////////////////////

  @Test
  public void statisticsOfOverlappingChunksAreNotUsedAfterChunklessFile() throws IOException {
    // the rows are 2:20, 3:30, 4:4
    SeriesScanScenario s = overlappingAfterChunklessFile();

    assertAggregate(s, aggregate(TSDataType.INT64, row(2, 20L), row(3, 30L), row(4, 4L)));
  }

  @Test
  public void fileStatisticsDoNotCountMemoryTwice() throws IOException {
    // timestamp 2 was updated in memory after its chunk was flushed: the rows are 1:1, 2:20
    SeriesScanScenario s = create(Model.NON_ALIGNED, ASC, TSDataType.INT64);
    FileNode open = s.addFile(false, true, 1);
    addDiskChunk(open, page(row(1, 1L), row(2, 2L)));
    s.addMemChunk(open, page(row(2, 20L)));
    s.config.streaming = false;

    assertAggregate(s, aggregate(TSDataType.INT64, row(1, 1L), row(2, 20L)));
  }

  @Test
  public void timeStatisticsDoNotCountRowsWithoutQueriedValues() throws IOException {
    // only s0 is read; it has no value at 2, so the scan returns two timestamps
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)));
    s.queryColumns(0);

    assertAggregate(s, aggregate(TSDataType.INT64, row(1, 1L), row(3, 3L)));
  }

  @Test
  public void timeStatisticsDoNotCountRowsWhoseValuesWereAllDeleted() throws IOException {
    // s1 was deleted everywhere, which leaves row 2 without any value
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(1).addAll(ranges(1, 3));

    assertAggregate(
        s, aggregate(TSDataType.INT64, TSDataType.INT64, row(1, 1L, null), row(3, 3L, null)));
  }

  @Test
  public void timeStatisticsDoNotCountADeletedRowOfADroppedValuePage() throws IOException {
    // the row at 1 is deleted. s1 has no other value in that page, so its page is deleted as a
    // whole and dropped instead of being marked modified; the time page is never marked either
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(
        file, page(row(1, null, 1L), row(2, 2L, null), row(3, 3L, null)), page(row(4, 4L, null)));
    file.timeDeletions = ranges(1, 1);

    assertAggregate(
        s,
        aggregate(
            TSDataType.INT64,
            TSDataType.INT64,
            row(2, 2L, null),
            row(3, 3L, null),
            row(4, 4L, null)));
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** An aligned device with two int sensors, read in full. */
  private static SeriesScanScenario alignedTree() {
    return create(Model.ALIGNED_TREE, ASC, TSDataType.INT64, TSDataType.INT64);
  }

  /** A deleted sequence file, an unordered file overlapping its end, a later sequence file. */
  private static SeriesScanScenario overlappingAfterChunklessFile() {
    SeriesScanScenario s = create(Model.NON_ALIGNED, ASC, TSDataType.INT64);
    FileNode deleted = s.addFile(true, false, 1);
    addDiskChunk(deleted, page(row(1, 1L), row(2, 2L)));
    deleted.timeDeletions = ranges(1, 2);
    FileNode unordered = s.addFile(false, false, 2);
    addDiskChunk(unordered, page(row(2, 20L), row(3, 30L)));
    FileNode later = s.addFile(true, false, 3);
    addDiskChunk(later, page(row(3, 3L), row(4, 4L)));
    return s;
  }

  private static Agg aggregate(TSDataType type, Row... rows) {
    Agg result = new Agg(Collections.singletonList(type));
    for (Row r : rows) {
      result.addRow(r);
    }
    return result;
  }

  private static Agg aggregate(TSDataType first, TSDataType second, Row... rows) {
    Agg result = new Agg(Arrays.asList(first, second));
    for (Row r : rows) {
      result.addRow(r);
    }
    return result;
  }

  /** The scan must return exactly these rows, in this order. */
  private static void assertRows(SeriesScanScenario s, Row... expected) throws IOException {
    assertRows(s, Arrays.asList(expected));
  }

  private static void assertRows(SeriesScanScenario s, List<Row> expected) throws IOException {
    // the expectation is written by hand; the oracle has to read the scenario the same way
    String oracleDifference = SeriesScanFuzzDriver.firstDifference(expected, s.expectedRows());
    if (oracleDifference != null) {
      throw new AssertionError(
          "the oracle reads the scenario differently: " + oracleDifference + "\n" + s.describe());
    }
    List<Row> actual = SeriesScanScenarioRunner.scanRows(s);
    String difference = SeriesScanFuzzDriver.firstDifference(expected, actual);
    if (difference != null) {
      throw new AssertionError(
          difference
              + "\n    expected "
              + expected
              + "\n    actual   "
              + actual
              + "\n"
              + s.describe());
    }
  }

  /** An aggregation that uses statistics whenever the scan says they are usable must add up. */
  private static void assertAggregate(SeriesScanScenario s, Agg expected) throws IOException {
    Agg actual = SeriesScanScenarioRunner.aggregateWithStatistics(s);
    String mismatch = expected.mismatch(actual);
    if (mismatch != null) {
      throw new AssertionError(
          "expected " + expected + " but got " + actual + " (" + mismatch + ")\n" + s.describe());
    }
  }
}
